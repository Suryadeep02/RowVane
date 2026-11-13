use rowvane_core::{
    Column, DataType, Identifier, Schema,
    sql::{Catalog, CatalogTable},
};

pub fn catalog() -> Catalog {
    let mut result = Catalog::default();
    for (name, columns) in [
        (
            "orders",
            vec![
                ("id", DataType::Int64, false),
                ("customer_id", DataType::Int64, true),
                ("amount", DataType::Int64, true),
                ("active", DataType::Bool, true),
            ],
        ),
        (
            "customers",
            vec![
                ("id", DataType::Int64, false),
                ("segment", DataType::Text, true),
            ],
        ),
    ] {
        let name = Identifier::new(name, false).unwrap();
        let columns = columns
            .into_iter()
            .map(|(n, t, nullable)| Column {
                name: Identifier::new(n, false).unwrap(),
                data_type: t,
                nullable,
            })
            .collect();
        result.tables.insert(
            name.clone(),
            CatalogTable {
                id: format!("{}-id", name.as_str()),
                name,
                schema: Schema::new(columns, 0).unwrap(),
            },
        );
    }
    result
}
