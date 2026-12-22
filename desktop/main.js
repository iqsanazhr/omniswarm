const { app, BrowserWindow, Menu, dialog, ipcMain } = require("electron");
const { spawn } = require("child_process");
const fs = require("fs");
const http = require("http");
const os = require("os");
const path = require("path");

const SWARM_PORT = Number(process.env.OMNISWARM_PORT || 8765);
const GATEWAY_PORT = Number(process.env.OMNISWARM_GATEWAY_PORT || 8081);
const MCP_PORT = Number(process.env.OMNISWARM_MCP_PORT || 8767);
const ADMIN_PORT = Number(process.env.OMNISWARM_ADMIN_PORT || 8768);

const DASHBOARD_URL = `http://127.0.0.1:${SWARM_PORT}`;
const OMNI_ADMIN_URL = `http://127.0.0.1:${ADMIN_PORT}`;
const OMNI_GATEWAY_URL = `http://127.0.0.1:${GATEWAY_PORT}`;

function resolveDataDir() {
  if (process.env.OMNISWARM_DATA_DIR) return process.env.OMNISWARM_DATA_DIR;
  const localApp = process.env.LOCALAPPDATA || path.join(os.homedir(), "AppData", "Local");
  const legacyDir = path.join(localApp, "GeminiOmni");
  if (fs.existsSync(legacyDir)) return legacyDir;
  return path.join(localApp, "OmniSwarm");
}

const OMNI_DATA_DIR = resolveDataDir();

function resolveDaemonExe() {
  const exeName = process.platform === "win32" ? "omniswarm.exe" : "omniswarm";
  const candidates = [
    process.resourcesPath ? path.join(process.resourcesPath, "bin", exeName) : "",
    path.join(__dirname, "bin", exeName),
    path.join(__dirname, "..", "target", "release", exeName),
    path.join(OMNI_DATA_DIR, exeName),
  ];
  for (const c of candidates) {
    if (c && fs.existsSync(c)) return c;
  }
  return "";
}

function isUrlUp(urlStr, timeoutMs = 600) {
  return new Promise((resolve) => {
    const req = http.get(urlStr, { timeout: timeoutMs }, (res) => {
      res.resume();
      resolve(res.statusCode >= 200 && res.statusCode < 500);
    });
    req.on("error", () => resolve(false));
    req.on("timeout", () => {
      req.destroy();
      resolve(false);
    });
  });
}

function readAdminToken() {
  try {
    const tokenPath = path.join(OMNI_DATA_DIR, "admin-token.txt");
    if (fs.existsSync(tokenPath)) {
      return fs.readFileSync(tokenPath, "utf8").trim();
    }
  } catch {}
  return "";
}

function httpJson(method, urlStr, bodyObj = null, extraHeaders = {}, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const payload = bodyObj !== null ? Buffer.from(JSON.stringify(bodyObj), "utf8") : null;
    const headers = { Accept: "application/json", ...extraHeaders };
    if (payload) {
      headers["Content-Type"] = "application/json; charset=utf-8";
      headers["Content-Length"] = String(payload.length);
    }
    const req = http.request(
      {
        hostname: u.hostname,
        port: u.port,
        path: u.pathname + u.search,
        method,
        headers,
        timeout: timeoutMs,
      },
      (res) => {
        const chunks = [];
        res.on("data", (c) => chunks.push(c));
        res.on("end", () => {
          const raw = Buffer.concat(chunks).toString("utf8");
          let data = {};
          try {
            data = raw ? JSON.parse(raw) : {};
          } catch {
            data = { raw };
          }
          resolve({ status: res.statusCode || 0, data });
        });
      }
    );
    req.on("error", reject);
    req.on("timeout", () => req.destroy(new Error("timeout")));
    if (payload) req.write(payload);
    req.end();
  });
}

let mainWindow = null;
let ownedDaemon = null;

async function ensureUnifiedDaemonRunning() {
  const [swarmUp, gwUp] = await Promise.all([
    isUrlUp(DASHBOARD_URL, 500),
    isUrlUp(OMNI_GATEWAY_URL, 500),
  ]);
  if (swarmUp && gwUp) return true;

  const exe = resolveDaemonExe();
  if (!exe) {
    dialog.showErrorBox(
      "OmniSwarm Daemon Missing",
      "Binary omniswarm.exe tidak ditemukan. Bangun dengan `cargo build --release` lalu salin ke desktop/bin/omniswarm.exe."
    );
    return false;
  }

  try {
    fs.mkdirSync(OMNI_DATA_DIR, { recursive: true });
  } catch {}

  const args = [
    "serve",
    "--data-dir",
    OMNI_DATA_DIR,
    "--gateway-port",
    String(GATEWAY_PORT),
    "--mcp-port",
    String(MCP_PORT),
    "--admin-port",
    String(ADMIN_PORT),
    "--swarm-port",
    String(SWARM_PORT),
  ];

  ownedDaemon = spawn(exe, args, {
    windowsHide: true,
    stdio: "ignore",
  });
  ownedDaemon.on("exit", () => {
    ownedDaemon = null;
  });

  for (let i = 0; i < 40; i++) {
    await new Promise((r) => setTimeout(r, 150));
    if (await isUrlUp(DASHBOARD_URL, 400)) return true;
  }
  return await isUrlUp(DASHBOARD_URL, 600);
}

function createWindow() {
  mainWindow = new BrowserWindow({
    width: 1320,
    height: 840,
    minWidth: 900,
    minHeight: 580,
    frame: false,
    roundedCorners: true,
    backgroundColor: "#ECECEE",
    title: "OmniSwarm",
    icon: path.join(__dirname, "icon.ico"),
    show: false,
    webPreferences: {
      preload: path.join(__dirname, "preload.js"),
      contextIsolation: true,
      nodeIntegration: false,
      webviewTag: true,
    },
  });

  mainWindow.once("ready-to-show", () => {
    if (mainWindow) mainWindow.show();
  });

  Menu.setApplicationMenu(null);
  mainWindow.webContents.on("before-input-event", (_evt, input) => {
    if (input.type !== "keyDown") return;
    if ((input.control || input.meta) && input.key.toLowerCase() === "r") {
      mainWindow.webContents.reload();
    } else if (input.key === "F12") {
      mainWindow.webContents.toggleDevTools();
    }
  });
  mainWindow.loadURL(DASHBOARD_URL);

  mainWindow.on("closed", () => {
    mainWindow = null;
  });
}

ipcMain.handle("win:close", () => {
  if (mainWindow) mainWindow.close();
});
ipcMain.handle("win:minimize", () => {
  if (mainWindow) mainWindow.minimize();
});
ipcMain.handle("win:toggle-maximize", () => {
  if (!mainWindow) return;
  if (mainWindow.isMaximized()) mainWindow.unmaximize();
  else mainWindow.maximize();
});
ipcMain.handle("dialog:pick-folder", async () => {
  if (!mainWindow) return { canceled: true, path: "" };
  const res = await dialog.showOpenDialog(mainWindow, {
    title: "Pilih Folder Workspace Proyek",
    properties: ["openDirectory"],
  });
  if (res.canceled || !res.filePaths || !res.filePaths.length) {
    return { canceled: true, path: "" };
  }
  return { canceled: false, path: res.filePaths[0] };
});

ipcMain.handle("omni:login-google", async (_evt, opts = {}) => {
  const token = readAdminToken();
  if (!token) {
    return { ok: false, error: `admin-token.txt tidak ditemukan di ${OMNI_DATA_DIR}` };
  }
  try {
    const resp = await httpJson(
      "POST",
      `${OMNI_ADMIN_URL}/api/native-engine/login`,
      opts || {},
      { "X-Admin-Token": token },
      310000
    );
    return { ok: resp.status >= 200 && resp.status < 300, status: resp.status, ...(resp.data || {}) };
  } catch (err) {
    return { ok: false, error: String(err) };
  }
});

ipcMain.handle("omni:gateway-status", async () => {
  try {
    const resp = await httpJson("GET", `${OMNI_GATEWAY_URL}/`, null, {}, 3000);
    return { ok: resp.status >= 200 && resp.status < 300, online: resp.status >= 200 && resp.status < 300, ...resp.data };
  } catch (err) {
    return { ok: false, online: false, error: String(err) };
  }
});

ipcMain.handle("omni:list-accounts", async () => {
  const token = readAdminToken();
  if (!token) return { ok: false, error: "admin-token.txt missing", accounts: [] };
  try {
    const resp = await httpJson("GET", `${OMNI_ADMIN_URL}/api/accounts`, null, { "X-Admin-Token": token }, 4000);
    if (resp.status >= 200 && resp.status < 300) {
      return { ok: true, accounts: resp.data.accounts || resp.data || [] };
    }
    return { ok: false, status: resp.status, error: resp.data?.error || "failed", accounts: [] };
  } catch (err) {
    return { ok: false, error: String(err), accounts: [] };
  }
});

ipcMain.handle("omni:patch-account", async (_evt, { id, patch }) => {
  const token = readAdminToken();
  if (!token) return { ok: false, error: "admin-token.txt missing" };
  try {
    const resp = await httpJson(
      "PATCH",
      `${OMNI_ADMIN_URL}/api/accounts/${encodeURIComponent(id)}`,
      patch,
      { "X-Admin-Token": token },
      4000
    );
    return { ok: resp.status >= 200 && resp.status < 300, status: resp.status, data: resp.data };
  } catch (err) {
    return { ok: false, error: String(err) };
  }
});

ipcMain.handle("omni:delete-account", async (_evt, { id }) => {
  const token = readAdminToken();
  if (!token) return { ok: false, error: "admin-token.txt missing" };
  try {
    const resp = await httpJson(
      "DELETE",
      `${OMNI_ADMIN_URL}/api/accounts/${encodeURIComponent(id)}`,
      null,
      { "X-Admin-Token": token },
      4000
    );
    return { ok: resp.status >= 200 && resp.status < 300, status: resp.status, data: resp.data };
  } catch (err) {
    return { ok: false, error: String(err) };
  }
});

app.whenReady().then(async () => {
  await ensureUnifiedDaemonRunning();
  createWindow();
});

app.on("window-all-closed", () => {
  if (ownedDaemon) {
    try {
      ownedDaemon.kill();
    } catch {}
    ownedDaemon = null;
  }
  app.quit();
});
