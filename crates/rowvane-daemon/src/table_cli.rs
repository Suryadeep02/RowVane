use crate::{
    api::{
        ReadCut, decode,
        table_inspection::{MAX_ROWS, Query, Request, Storage},
    },
    client_submit::{Client, input_bytes, open_private_directory, read_session, same_live_session},
};
use rowvane_core::{
    DataType, Error, Result, Row, Value,
    durable::{DecimalU64, Id, TableDefinition},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Deserialize)]
struct Status {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
    capabilities: Vec<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Continuation {
    table_id: Id,
    expected: ReadCut,
    after: Value,
}

pub(crate) enum Input<'a> {
    Lookup(&'a Path),
    AfterKey(&'a Path),
    Continuation(&'a Path),
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Report {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    table_id: Id,
    pub(crate) definition: TableDefinition,
    pub(crate) schema_version: DecimalU64,
    pub(crate) storage: Storage,
    pub(crate) total_rows: DecimalU64,
    pub(crate) rows: Vec<Row>,
    truncated: bool,
    #[serde(skip_deserializing)]
    next: Option<Continuation>,
}

fn input_error() -> Error {
    Error::new(
        "TABLE_INSPECTION_INPUT",
        "provide one regular JSON file with a typed key or a continuation for this table",
    )
}

fn valid_key(key: &Value) -> bool {
    !key.is_null()
        && matches!(key.data_type(), DataType::Int64 | DataType::Text)
        && key.validate().is_ok()
}

fn shifted_cut() -> Error {
    Error::new("TABLE_CUT_CHANGED", "start again at the current table cut")
}

pub(crate) async fn inspect(
    runtime_path: &Path,
    table: Id,
    input: Option<Input<'_>>,
    consent: bool,
) -> Result<Report> {
    let read = |file| input_bytes(file, 128 * 1024).map_err(|_| input_error());
    let (query, continuation) = match input {
        Some(Input::Continuation(file)) => {
            let next: Continuation = decode(&read(file)?).map_err(|_| input_error())?;
            if next.table_id != table || !valid_key(&next.after) {
                return Err(input_error());
            }
            (
                Query::Page {
                    after: Some(next.after),
                },
                Some(next.expected),
            )
        }
        Some(Input::Lookup(file) | Input::AfterKey(file)) => {
            let key: Value = decode(&read(file)?).map_err(|_| input_error())?;
            if !valid_key(&key) {
                return Err(input_error());
            }
            let query = if matches!(input, Some(Input::Lookup(_))) {
                Query::Lookup { key }
            } else {
                Query::Page { after: Some(key) }
            };
            (query, None)
        }
        None => (Query::Page { after: None }, None),
    };
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    let supports = |feature| status.capabilities.iter().any(|name| name == feature);
    let capability = if matches!(query, Query::Lookup { .. }) {
        "table_inspection"
    } else {
        "table_paging"
    };
    if status.api_major != 1 || !supports(capability) {
        return Err(Error::new(
            "TABLE_INSPECTION_UNSUPPORTED",
            "the workspace does not provide table paging",
        ));
    }
    if !consent && supports("encrypted_storage") && !supports("disk_backed_base") {
        return Err(Error::new(
            "PLAINTEXT_EXPORT_CONFIRMATION",
            "table inspection prints unencrypted rows; use --confirm-plaintext yes to proceed",
        ));
    }
    let expected = ReadCut {
        instance_id: status.instance_id,
        run_id: client.run_id.clone(),
        published_commit: status.published_commit,
    };
    if continuation.is_some_and(|cut| cut != expected) {
        return Err(shifted_cut());
    }
    let request = Request { expected, query };
    let mut report: Report = client.inspect_table(&table, &request).await?;
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(shifted_cut());
    }
    if !consent && supports("encrypted_storage") && report.storage != Storage::Disk {
        return Err(Error::new(
            "PLAINTEXT_EXPORT_CONFIRMATION",
            "the workspace returned an unencrypted row response",
        ));
    }
    if let Some(after) = report.next_key(&table, &request)? {
        report.next = Some(Continuation {
            table_id: table,
            expected: request.expected,
            after,
        });
    }
    Ok(report)
}

impl Report {
    pub(crate) fn next_key(&self, table: &Id, request: &Request) -> Result<Option<Value>> {
        let invalid = || {
            Error::new(
                "TABLE_INSPECTION_MISMATCH",
                "the daemon returned an inconsistent table page",
            )
        };
        if &self.table_id != table
            || self.instance_id != request.expected.instance_id
            || self.run_id != request.expected.run_id
            || self.published_commit != request.expected.published_commit
            || self.schema_version.get() == 0
            || self.rows.len() > MAX_ROWS
            || self.rows.len() as u64 > self.total_rows.get()
        {
            return Err(invalid());
        }
        let schema = self.definition.schema().map_err(|_| invalid())?;
        let primary = schema.primary_key();
        let key_type = schema.columns()[primary].data_type;
        let (lookup, after) = match &request.query {
            Query::Lookup { key } => (Some(key), None),
            Query::Page { after } => (None, after.as_ref()),
            Query::Preview => (None, None),
        };
        if lookup
            .or(after)
            .is_some_and(|key| key.data_type() != key_type)
        {
            return Err(invalid());
        }
        if self.storage == Storage::Disk {
            return if self.rows.is_empty() && !self.truncated {
                Ok(None)
            } else {
                Err(invalid())
            };
        }
        let partial = (self.rows.len() as u64) < self.total_rows.get();
        let bad_count = if lookup.is_some() {
            self.truncated || self.rows.len() > 1
        } else if after.is_some() {
            self.truncated && (!partial || self.rows.is_empty())
        } else {
            self.truncated != partial || (partial && self.rows.is_empty())
        };
        if bad_count {
            return Err(invalid());
        }
        let mut previous = after;
        for row in &self.rows {
            schema.validate(row).map_err(|_| invalid())?;
            let key = &row[primary];
            if lookup.is_some_and(|requested| requested != key)
                || previous.is_some_and(|last| last >= key)
            {
                return Err(invalid());
            }
            previous = Some(key);
        }
        Ok(previous.filter(|_| self.truncated).cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn continuation_uses_the_primary_column_and_rejects_conflicting_rows_and_metadata() {
        let table = Id::new("49232bd0-c00d-42d8-aa7b-000000000001").unwrap();
        let primary = "49232bd0-c00d-42d8-aa7b-000000000002";
        let label = "49232bd0-c00d-42d8-aa7b-000000000003";
        let instance = Id::new("49232bd0-c00d-42d8-aa7b-000000000004").unwrap();
        let run = Id::new("49232bd0-c00d-42d8-aa7b-000000000005").unwrap();
        let expected = ReadCut {
            instance_id: instance.clone(),
            run_id: run.clone(),
            published_commit: DecimalU64::new(7),
        };
        let request = Request {
            expected,
            query: Query::Page {
                after: Some(Value::Text(Some("A\r".into()))),
            },
        };
        let reply = json!({
            "instance_id": instance, "run_id": run, "published_commit": "7", "request_id": "1",
            "table_id": table, "storage": "memory", "total_rows": "45", "schema_version": "2",
            "definition": {
                "name": "Recent reads", "primary_key_column_id": primary,
                "columns": [
                    {"column_id":label,"name":"note","type":"text","nullable":true},
                    {"column_id":primary,"name":"id","type":"text","nullable":false},
                ],
            },
            "rows": [[{"type":"text","value":null},{"type":"text","value":"A\r\n"}],
                     [{"type":"text","value":"sample"},{"type":"text","value":"A\r\nB"}]],
            "truncated": true,
        });
        let report: Report = serde_json::from_value(reply.clone()).unwrap();
        assert_eq!(
            report.next_key(&table, &request).unwrap(),
            Some(Value::Text(Some("A\r\nB".into())))
        );

        for (field, value) in [
            ("/definition/columns/0/column_id", json!(primary)),
            ("/definition/columns/1/nullable", json!(true)),
            ("/definition/columns/1/name", json!("note")),
            ("/published_commit", json!("8")),
            ("/run_id", json!(instance)),
            ("/table_id", json!(instance)),
            ("/schema_version", json!("0")),
            ("/rows/0/1/value", json!("A\r")),
            ("/rows/1/1/value", json!("A\r\n")),
            ("/rows/0/1/value", serde_json::Value::Null),
            ("/rows/0/0", json!({"type":"int64","value":"3"})),
            ("/rows", json!([])),
            ("/total_rows", json!("2")),
            ("/storage", json!("disk")),
        ] {
            let mut bad = reply.clone();
            *bad.pointer_mut(field).unwrap() = value;
            let report: Report = serde_json::from_value(bad).unwrap();
            assert_eq!(
                report.next_key(&table, &request).unwrap_err().code,
                "TABLE_INSPECTION_MISMATCH",
                "{field}"
            );
        }

        let mut end = reply;
        end["rows"] = json!([]);
        end["truncated"] = json!(false);
        let report: Report = serde_json::from_value(end).unwrap();
        assert_eq!(report.next_key(&table, &request).unwrap(), None);
    }
}
