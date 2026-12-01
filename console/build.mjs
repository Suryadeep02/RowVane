import { copyFile, mkdir, readFile } from "node:fs/promises";
import { build } from "esbuild";

const runtimePackages = ["react", "react-dom", "scheduler"];
const notices = await Promise.all(runtimePackages.map((name) =>
  readFile(`node_modules/${name}/LICENSE`, "utf8")
));
const licenseBanner = `/*! Third-party licenses (${runtimePackages.join(", ")})
${[...new Set(notices)].map((notice) => notice.trimEnd()).join("\n\n")}
*/`;

await mkdir("dist", { recursive: true });
await build({
  entryPoints: ["src/main.tsx"],
  outfile: "dist/rowvane.js",
  bundle: true,
  minify: true,
  jsx: "automatic",
  format: "esm",
  legalComments: "inline",
  banner: { js: licenseBanner },
});
await copyFile("index.html", "dist/index.html");
