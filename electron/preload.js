const { contextBridge } = require("electron");

// A helyi felület a felhős szerverhez csatlakozik (WebSocket + WSS).
// Ha később saját/helyi szervert használunk, itt elég átírni.
contextBridge.exposeInMainWorld("RFP_SERVER", "remote-fp.onrender.com");
