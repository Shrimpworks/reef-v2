// Count the results Gradle wrote. Fails when a test failed or was skipped, or when none ran.
import { existsSync, readdirSync, readFileSync } from "node:fs";

const folder = process.argv[2];
const count = { tests: 0, skipped: 0, failures: 0, errors: 0 };
const files = existsSync(folder) ? readdirSync(folder) : [];
for (const file of files.filter((name) => name.endsWith(".xml"))) {
  const xml = readFileSync(`${folder}/${file}`, "utf8");
  const suite = xml.match(/<testsuite [^>]*>/)[0];
  for (const key of Object.keys(count)) count[key] += Number(suite.match(` ${key}="(\\d+)"`)[1]);
  for (const [, name, body] of xml.matchAll(/<testcase name="([^"]*)"[^>]*[^/]>([\s\S]*?)<\/testcase>/g)) {
    if (/<(skipped|failure|error)\b/.test(body)) {
      console.log(`${body.includes("<skipped") ? "skipped" : "FAILED"}  ${file.slice(5, -4).split(".").pop()}  ${name}`);
      const why = body.match(/<(?:failure|error) message="([^"]*)"/)?.[1];
      if (why) console.log(`        ${why.replace(/&#10;/g, " ").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&amp;/g, "&").slice(0, 400)}`);
    }
  }
}
const failed = count.failures + count.errors;
console.log(`${count.tests - failed - count.skipped} passed, ${failed} failed, ${count.skipped} skipped`);
process.exit(count.tests > 0 && failed === 0 && count.skipped === 0 ? 0 : 1);
