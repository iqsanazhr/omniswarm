const { contextBridge, ipcRenderer } = require("electron");

contextBridge.exposeInMainWorld("swarmWindow", {
  isElectron: true,
  close: () => ipcRenderer.invoke("win:close"),
  minimize: () => ipcRenderer.invoke("win:minimize"),
  toggleMaximize: () => ipcRenderer.invoke("win:toggle-maximize"),
  pickFolder: () => ipcRenderer.invoke("dialog:pick-folder"),
});

contextBridge.exposeInMainWorld("omniBridge", {
  isAvailable: true,
  loginGoogle: (opts) => ipcRenderer.invoke("omni:login-google", opts || {}),
  listAccounts: () => ipcRenderer.invoke("omni:list-accounts"),
  patchAccount: (id, patch) => ipcRenderer.invoke("omni:patch-account", { id, patch }),
  deleteAccount: (id) => ipcRenderer.invoke("omni:delete-account", { id }),
  gatewayStatus: () => ipcRenderer.invoke("omni:gateway-status"),
});
