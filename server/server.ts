import express from "express";
import { createServer } from "node:http";
import { Server } from "socket.io";

type Participant = {
    pseudo: string;
    room: string | null;
};

// Ces deux types serviront pour les sondages et les votes à l'étape 2.
type Poll = {
    id: number;
    room: string;
    question: string;
    choices: string[];
    open: boolean;
};

type Vote = {
    pollId: Poll["id"];
    pseudo: Participant["pseudo"];
    choice: string;
};

type ClientEvents = {
    "room:join": (room: unknown) => void;
    "room:leave": () => void;
};

type ServerEvents = {
    "session:ready": (data: { pseudo: string; rooms: string[] }) => void;
    "room:joined": (room: string | null) => void;
    "room:members": (data: { room: string; pseudos: string[] }) => void;
    "room:error": (reason: string) => void;
};

const ADMIN_TOKEN = process.env.ADMIN_TOKEN;
if (!ADMIN_TOKEN) {
    console.error("ADMIN_TOKEN manquant : voir .env.example");
    process.exit(1);
}

const ROOMS = ["js", "php", "devops"];
const participants = new Map<string, Participant>(); // socket.id → participant

const app = express();
const server = createServer(app);
const io = new Server<ClientEvents, ServerEvents>(server, {
    transports: ["websocket"], // Pas de polling, même au démarrage.
});

// F1 : vérifier le pseudo AVANT d'accepter la connexion.
io.use((socket, next) => {
    const pseudo: unknown = socket.handshake.auth.pseudo;
    if (typeof pseudo !== "string" || pseudo.trim() === "") {
        return next(new Error("Le pseudo est obligatoire."));
    }

    const cleanPseudo = pseudo.trim();
    for (const participant of participants.values()) {
        if (participant.pseudo === cleanPseudo) {
            return next(new Error("Ce pseudo est déjà pris."));
        }
    }

    participants.set(socket.id, { pseudo: cleanPseudo, room: null });
    // Libérer aussi le pseudo si la connexion est interrompue pendant le handshake.
    socket.conn.once("close", () => participants.delete(socket.id));
    next();
});

// F3 : envoyer la liste uniquement à la salle concernée.
function sendMembers(room: string) {
    const pseudos = [...participants.values()]
        .filter((participant) => participant.room === room)
        .map((participant) => participant.pseudo);

    io.to(room).emit("room:members", { room, pseudos });
}

io.on("connection", (socket) => {
    const participant = participants.get(socket.id);
    if (!participant) return;

    socket.emit("session:ready", { pseudo: participant.pseudo, rooms: ROOMS });

    // F2 : le serveur quitte l'ancienne salle avant de rejoindre la nouvelle.
    socket.on("room:join", (room) => {
        if (typeof room !== "string" || !ROOMS.includes(room)) {
            socket.emit("room:error", "Cette salle n'existe pas.");
            return;
        }

        if (participant.room) {
            const oldRoom = participant.room;
            socket.leave(oldRoom);
            participant.room = null;
            sendMembers(oldRoom);
        }

        socket.join(room);
        participant.room = room;
        socket.emit("room:joined", room);
        sendMembers(room);
    });

    socket.on("room:leave", () => {
        if (!participant.room) return;
        const oldRoom = participant.room;
        socket.leave(oldRoom);
        participant.room = null;
        socket.emit("room:joined", null);
        sendMembers(oldRoom);
    });

    socket.on("disconnect", () => {
        participants.delete(socket.id);
        if (participant.room) sendMembers(participant.room);
    });
});

// F4 : même middleware que dans tp5_admin, dans un namespace séparé.
const admin = io.of("/admin");
admin.use((socket, next) => {
    const token: unknown = socket.handshake.auth.token;
    if (token !== ADMIN_TOKEN) {
        return next(new Error("Token animateur incorrect."));
    }
    next();
});

// Étape 2 : ajouter ici les événements d'ouverture et de clôture des sondages.

server.listen(4000, "0.0.0.0", () => {
    console.log("Serveur Socket.IO sur le port 4000");
});
