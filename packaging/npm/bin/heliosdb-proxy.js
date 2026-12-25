#!/usr/bin/env node
"use strict";

const { spawn, spawnSync } = require("child_process");
const crypto = require("crypto");
const fs = require("fs");
const https = require("https");
const os = require("os");
const path = require("path");

const pkg = require("../package.json");

const DEFAULT_REPO = "HeliosDatabase/HeliosDB-Proxy";
const MAX_REDIRECTS = 10;
const REQUEST_TIMEOUT_MS = 120000;
const VERSION_RE = /^v?\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/;
const REPO_RE = /^[\w-]+\/(?!\.\.?$)[\w.-]+$/;
const SHA256_RE = /^[0-9a-f]{64}$/;

function fail(msg) {
  process.stderr.write(`heliosdb-proxy (npx): error: ${msg}\n`);
  process.exit(1);
}

function resolveArtifact(platform, arch) {
  let osName;
  if (platform === "linux") {
    osName = "linux";
  } else if (platform === "darwin") {
    osName = "macos";
  } else {
    fail(`unsupported operating system: ${platform} (supported: linux, darwin)`);
  }

  let archName;
  if (arch === "x64") {
    archName = "x86_64";
  } else if (arch === "arm64") {
    archName = "aarch64";
  } else {
    fail(`unsupported CPU architecture: ${arch} (supported: x64, arm64)`);
  }

  return `heliosdb-proxy-${osName}-${archName}`;
}

// The Linux binaries are linked against glibc: they do not start on musl or an older glibc.
function checkLibc() {
  const need = "the Linux binaries need glibc 2.28 or newer";
  const found = process.report.getReport().header.glibcVersionRuntime;
  if (!found) {
    fail(`${need}; musl is not supported`);
  }
  const [major, minor] = found.split(".").map(Number);
  if (major < 2 || (major === 2 && minor < 28)) {
    fail(`${need}; this system has glibc ${found}`);
  }
}

function resolveRepo() {
  const repo = process.env.HELIOS_PROXY_REPO || DEFAULT_REPO;
  if (!REPO_RE.test(repo)) {
    fail(`invalid HELIOS_PROXY_REPO: ${repo} (expected <owner>/<name>)`);
  }
  return repo;
}

function resolveVersionTag() {
  const raw = (process.env.HELIOS_PROXY_VERSION || pkg.version || "").trim();
  if (!raw) {
    fail("unable to determine HeliosProxy release version");
  }
  if (raw === "latest") {
    return "latest";
  }
  if (!VERSION_RE.test(raw)) {
    fail(`invalid HELIOS_PROXY_VERSION: ${raw}`);
  }
  return raw.startsWith("v") ? raw : `v${raw}`;
}

function resolveCacheRoot() {
  if (process.env.HELIOS_PROXY_CACHE_DIR) {
    return process.env.HELIOS_PROXY_CACHE_DIR;
  }
  if (process.platform === "darwin") {
    return path.join(os.homedir(), "Library", "Caches", "heliosdb-proxy");
  }
  const base = process.env.XDG_CACHE_HOME || path.join(os.homedir(), ".cache");
  return path.join(base, "heliosdb-proxy");
}

function httpsGetFollow(urlStr, onResponse, redirectsLeft = MAX_REDIRECTS) {
  return new Promise((resolve, reject) => {
    let parsed;
    try {
      parsed = new URL(urlStr);
    } catch (err) {
      reject(new Error(`invalid URL: ${urlStr}`));
      return;
    }
    if (parsed.protocol !== "https:") {
      reject(new Error(`refusing non-HTTPS URL: ${urlStr}`));
      return;
    }

    const req = https.get(
      parsed,
      {
        headers: { "User-Agent": `heliosdb-proxy-npx/${pkg.version}` },
        timeout: REQUEST_TIMEOUT_MS,
      },
      (res) => {
        const status = res.statusCode || 0;
        if ([301, 302, 303, 307, 308].includes(status) && res.headers.location) {
          res.resume();
          if (redirectsLeft <= 0) {
            reject(new Error(`too many redirects fetching ${urlStr}`));
            return;
          }
          const nextUrl = new URL(res.headers.location, parsed).toString();
          resolve(httpsGetFollow(nextUrl, onResponse, redirectsLeft - 1));
          return;
        }
        if (status < 200 || status >= 300) {
          res.resume();
          reject(new Error(`HTTP ${status} fetching ${urlStr}`));
          return;
        }
        Promise.resolve(onResponse(res, parsed.toString())).then(resolve, reject);
      }
    );

    req.on("timeout", () => {
      req.destroy(new Error(`request timed out fetching ${urlStr}`));
    });
    req.on("error", reject);
  });
}

function downloadFile(urlStr, destPath) {
  return httpsGetFollow(urlStr, (res) => {
    return new Promise((resolve, reject) => {
      const out = fs.createWriteStream(destPath);
      res.on("error", (err) => {
        out.destroy();
        reject(err);
      });
      out.on("error", reject);
      out.on("finish", () => {
        out.close((err) => (err ? reject(err) : resolve()));
      });
      res.pipe(out);
    });
  });
}

function resolveLatestTag(repo) {
  const url = `https://github.com/${repo}/releases/latest`;
  return httpsGetFollow(url, (res, finalUrl) => {
    res.resume();
    const match = finalUrl.match(/\/releases\/tag\/([^/?#]+)/);
    if (!match || !VERSION_RE.test(match[1])) {
      throw new Error(`unable to resolve latest release tag from ${finalUrl}`);
    }
    return match[1];
  });
}

function sha256File(filePath) {
  return new Promise((resolve, reject) => {
    const hash = crypto.createHash("sha256");
    const stream = fs.createReadStream(filePath);
    stream.on("error", reject);
    stream.on("data", (chunk) => hash.update(chunk));
    stream.on("end", () => resolve(hash.digest("hex")));
  });
}

function parseExpectedSha256(content, checksumName) {
  const firstToken = content.trim().split(/\s+/)[0].toLowerCase();
  if (!SHA256_RE.test(firstToken)) {
    throw new Error(`malformed SHA-256 checksum in ${checksumName}`);
  }
  return firstToken;
}

async function ensureBinary(repo, tag, artifact, cacheRoot) {
  const resolvedTag = tag === "latest" ? await resolveLatestTag(repo) : tag;
  const binDir = path.join(cacheRoot, repo, resolvedTag, artifact);
  const binPath = path.join(binDir, "heliosdb-proxy");

  if (fs.existsSync(binPath)) {
    return binPath;
  }

  fs.mkdirSync(binDir, { recursive: true });
  const tmpDir = fs.mkdtempSync(path.join(binDir, ".dl-"));

  try {
    const tarballName = `${artifact}.tar.gz`;
    const checksumName = `${tarballName}.sha256`;
    const baseUrl = `https://github.com/${repo}/releases/download/${resolvedTag}`;
    const tarballPath = path.join(tmpDir, tarballName);
    const checksumPath = path.join(tmpDir, checksumName);

    process.stderr.write(
      `heliosdb-proxy (npx): downloading ${resolvedTag} (${artifact})...\n`
    );
    await downloadFile(`${baseUrl}/${tarballName}`, tarballPath);
    await downloadFile(`${baseUrl}/${checksumName}`, checksumPath);

    const expected = parseExpectedSha256(
      fs.readFileSync(checksumPath, "utf8"),
      checksumName
    );
    const actual = await sha256File(tarballPath);
    if (actual !== expected) {
      throw new Error(
        `SHA-256 mismatch for ${tarballName}: expected ${expected}, got ${actual}`
      );
    }

    const extractDir = path.join(tmpDir, "extract");
    fs.mkdirSync(extractDir, { recursive: true });
    const tarRes = spawnSync("tar", ["-xzf", tarballPath, "-C", extractDir], {
      stdio: ["ignore", "ignore", "pipe"],
      encoding: "utf8",
    });
    if (tarRes.error) {
      throw new Error(`failed to run tar: ${tarRes.error.message}`);
    }
    if (tarRes.status !== 0) {
      throw new Error(`tar extraction failed: ${(tarRes.stderr || "").trim()}`);
    }

    const candidatePrimary = path.join(extractDir, artifact);
    const candidateFallback = path.join(extractDir, "heliosdb-proxy");
    const extracted = fs.existsSync(candidatePrimary)
      ? candidatePrimary
      : fs.existsSync(candidateFallback)
        ? candidateFallback
        : null;
    if (!extracted) {
      throw new Error(
        `archive ${tarballName} did not contain expected binary (${artifact} or heliosdb-proxy)`
      );
    }

    const staged = path.join(binDir, `.heliosdb-proxy.tmp.${process.pid}.${Date.now()}`);
    fs.copyFileSync(extracted, staged);
    fs.chmodSync(staged, 0o755);
    fs.renameSync(staged, binPath);
    return binPath;
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

// Whether this process is in the foreground process group of its terminal. A Ctrl-C there
// goes to the whole group, so to the child as well.
function inTerminalForeground() {
  let group;
  let foreground;
  if (process.platform === "linux") {
    // The command name before these fields may contain spaces and parentheses.
    const stat = fs.readFileSync("/proc/self/stat", "utf8");
    [, , group, , , foreground] = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
  } else {
    const args = ["-o", "pgid=", "-o", "tpgid=", "-p", String(process.pid)];
    const ps = spawnSync("ps", args, { encoding: "utf8" });
    [group, foreground] = (ps.stdout || "").trim().split(/\s+/);
  }
  return group === foreground;
}

function runBinary(binPath, args) {
  const child = spawn(binPath, args, { stdio: "inherit" });

  const forwardSignal = (sig) => {
    // child.killed only says that some signal was sent, not that the child ended.
    if (child.exitCode !== null || child.signalCode !== null) {
      return;
    }
    // The proxy drains on the first SIGINT and exits at once on the second.
    if (sig === "SIGINT" && inTerminalForeground()) {
      return;
    }
    child.kill(sig);
  };
  const signals = ["SIGINT", "SIGTERM", "SIGHUP", "SIGUSR2"];
  for (const sig of signals) {
    process.on(sig, () => forwardSignal(sig));
  }

  child.on("error", (err) => {
    fail(`failed to execute ${binPath}: ${err.message}`);
  });

  child.on("exit", (code, signal) => {
    if (signal) {
      const signo = os.constants.signals[signal];
      process.exit(typeof signo === "number" ? 128 + signo : 1);
    }
    process.exit(code === null ? 1 : code);
  });
}

async function main() {
  const repo = resolveRepo();
  const tag = resolveVersionTag();
  const artifact = resolveArtifact(process.platform, process.arch);
  if (process.platform === "linux") {
    checkLibc();
  }
  const cacheRoot = resolveCacheRoot();

  const binPath = await ensureBinary(repo, tag, artifact, cacheRoot);
  runBinary(binPath, process.argv.slice(2));
}

main().catch((err) => {
  fail(err && err.message ? err.message : String(err));
});
