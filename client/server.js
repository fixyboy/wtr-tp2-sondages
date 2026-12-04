import express from "express";
import { resolve } from "node:path";

const app = express();

// Servir la bibliothèque installée par npm : aucun CDN nécessaire.
app.get("/socket.io.js", (req, res) => {
    res.sendFile(resolve("node_modules/socket.io-client/dist/socket.io.min.js"));
});
app.use(express.static("public"));

app.listen(3000, "0.0.0.0", () => {
    console.log("Client sur http://localhost:3000");
});
