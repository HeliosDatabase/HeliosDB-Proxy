"use strict";

// Run: node --test packaging/npm/test/launcher.test.js
// The launcher finds a stub proxy in its cache, so nothing is downloaded.

const assert = require("node:assert/strict");
const { spawn, spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const test = require("node:test");

const pkg = require("../package.json");

const LAUNCHER = path.join(__dirname, "..", "bin", "heliosdb-proxy.js");
const OFFICIAL = "HeliosDatabase/HeliosDB-Proxy";
const ARTIFACT = [
  "heliosdb-proxy",
  process.platform === "darwin" ? "macos" : "linux",
  process.arch === "arm64" ? "aarch64" : "x86_64",
].join("-");
const linuxOnly = { skip: process.platform !== "linux" && "Linux only" };

// Prints each signal it gets; SIGTERM ends it with exit code 7, after the signals that
// were already pending.
const STUB = `#!${process.execPath}
if (process.argv[2] === "--version") {
  console.log("REPOSITORY");
  process.exit(0);
}
for (const name of ["SIGINT", "SIGHUP", "SIGUSR2", "SIGTERM"]) {
  process.on(name, () => {
    console.log("got " + name);
    if (name === "SIGTERM") setTimeout(() => process.exit(7), 50);
  });
}
setInterval(() => {}, 1000);
console.log("launcher " + process.ppid + " args " + process.argv.slice(2).join(" "));
`;

function environment(t, repositories, extra = {}) {
  const base = process.env.HDB_TEST_TMPDIR || path.join(os.homedir(), ".cache", "wt-tmp");
  fs.mkdirSync(base, { recursive: true, mode: 0o700 });
  const cache = fs.mkdtempSync(path.join(base, "npm-"));
  t.after(() => fs.rmSync(cache, { recursive: true, force: true }));
  for (const repo of repositories) {
    const dir = path.join(cache, repo, "v9.9.9", ARTIFACT);
    fs.mkdirSync(dir, { recursive: true });
    const stub = STUB.replace("REPOSITORY", `stub of ${repo}`);
    fs.writeFileSync(path.join(dir, "heliosdb-proxy"), stub, { mode: 0o755 });
  }
  const env = { ...process.env, HELIOS_PROXY_CACHE_DIR: cache, HELIOS_PROXY_VERSION: "v9.9.9" };
  delete env.HELIOS_PROXY_REPO;
  return { ...env, ...extra };
}

function killAfter(t, group) {
  t.after(() => {
    try {
      process.kill(-group, "SIGKILL");
    } catch {
      // The whole process group has ended.
    }
  });
}

// Start a command in a session of its own, without a terminal, and follow its output.
function start(t, command, args, env) {
  const child = spawn(command, args, {
    env,
    detached: true,
    stdio: ["pipe", "pipe", "inherit"],
  });
  killAfter(t, child.pid);
  const run = { child, output: "" };
  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (text) => {
    run.output += text;
    child.emit("text");
  });
  run.closed = new Promise((resolve) => child.on("close", resolve));
  run.shows = async (pattern) => {
    while (!pattern.test(run.output)) {
      await new Promise((resolve) => child.once("text", resolve));
    }
    return run.output.match(pattern);
  };
  return run;
}

test("every signal reaches the running proxy", { timeout: 60000 }, async (t) => {
  const run = start(t, process.execPath, [LAUNCHER, "-c", "x"], environment(t, [OFFICIAL]));
  await run.shows(/args -c x\n/);
  for (const signal of ["SIGHUP", "SIGUSR2", "SIGINT", "SIGTERM"]) {
    run.child.kill(signal);
    await run.shows(new RegExp(`got ${signal}\n`));
  }
  assert.equal(await run.closed, 7, "the exit code of the proxy comes back");
});

test("Ctrl-C in a terminal reaches the proxy once", { timeout: 60000 }, async (t) => {
  const terminal = "import pty, sys; pty.spawn(sys.argv[1:])";
  const args = ["-c", terminal, process.execPath, LAUNCHER];
  const run = start(t, "python3", args, environment(t, [OFFICIAL]));
  const launcher = Number((await run.shows(/launcher (\d+) /))[1]);
  killAfter(t, launcher); // it leads the session of the terminal
  run.child.stdin.write("\x03");
  await run.shows(/got SIGINT/);
  // The launcher handles its own SIGINT before this one.
  process.kill(launcher, "SIGTERM");
  await run.shows(/got SIGTERM/);
  await run.closed;
  assert.equal(run.output.match(/got SIGINT/g).length, 1, run.output);
});

test("each repository has its own cached binary", (t) => {
  const env = environment(t, [OFFICIAL, "someone/fork"]);
  const version = (repo) =>
    spawnSync(process.execPath, [LAUNCHER, "--version"], {
      env: { ...env, HELIOS_PROXY_REPO: repo },
      encoding: "utf8",
    });
  assert.equal(version("").stdout, `stub of ${OFFICIAL}\n`);
  assert.equal(version("someone/fork").stdout, "stub of someone/fork\n");
  for (const repo of ["fork", "../..", "a/..", "a/b/c"]) {
    const { status, stderr } = version(repo);
    assert.equal(status, 1);
    assert.match(stderr, /invalid HELIOS_PROXY_REPO/);
  }
});

for (const [name, glibc, message] of [
  ["musl", "undefined", /need glibc 2\.28 or newer; musl is not supported/],
  ["an older glibc", '"2.17"', /need glibc 2\.28 or newer; this system has glibc 2\.17/],
]) {
  test(`${name} is refused before the binary is started`, linuxOnly, (t) => {
    const env = environment(t, [OFFICIAL]);
    const preload = path.join(env.HELIOS_PROXY_CACHE_DIR, "preload.js");
    const report = `{ header: { glibcVersionRuntime: ${glibc} } }`;
    fs.writeFileSync(preload, `process.report.getReport = () => (${report});\n`);
    const { status, stdout, stderr } = spawnSync(
      process.execPath,
      ["--require", preload, LAUNCHER, "--version"],
      { env, encoding: "utf8" }
    );
    assert.equal(status, 1);
    assert.equal(stdout, "");
    assert.match(stderr, message);
  });
}

test("the package states what Linux needs and still installs on macOS", () => {
  assert.match(pkg.description, /glibc 2\.28 or newer; musl is not supported/);
  // npm refuses a package with a libc field on every system other than Linux.
  assert.equal(pkg.libc, undefined);
});
