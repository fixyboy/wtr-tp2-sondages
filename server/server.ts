import express from "express";
import { createServer } from "node:http";
import { Server } from "socket.io";

type Participant = {
    pseudo: string;
    room: string | null;
};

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

type Reply = { ok: boolean; message: string };
type Ack = (reply: Reply) => void;
type PollState = {
    room: string;
    poll: Poll | null;
    results: { choice: string; count: number }[];
};

type ClientEvents = {
    "room:join": (room: unknown) => void;
    "room:leave": () => void;
    "poll:open": (data: unknown, reply: Ack) => void;
    "poll:close": (room: unknown, reply: Ack) => void;
    "poll:vote": (data: unknown, reply: Ack) => void;
};

type ServerEvents = {
    "session:ready": (data: { pseudo: string; rooms: string[] }) => void;
    "room:joined": (room: string | null) => void;
    "room:members": (data: { room: string; pseudos: string[] }) => void;
    "room:error": (reason: string) => void;
    "admin:ready": (rooms: string[]) => void;
    "poll:state": (state: PollState) => void;
};

const ADMIN_TOKEN = process.env.ADMIN_TOKEN;
if (!ADMIN_TOKEN) {
    console.error("ADMIN_TOKEN manquant : voir .env.example");
    process.exit(1);
}

const ROOMS = ["js", "php", "devops"];
const participants = new Map<string, Participant>(); // socket.id → participant
const polls: Poll[] = [];
const votes: Vote[] = []; // Conservés même si le participant se déconnecte.
let nextPollId = 1;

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

// Le dernier sondage reste affiché après sa clôture.
function getPollState(room: string): PollState {
    const poll = polls.filter((poll) => poll.room === room).at(-1) || null;
    const results = poll ? poll.choices.map((choice) => ({
        choice,
        count: votes.filter((vote) => vote.pollId === poll.id && vote.choice === choice).length,
    })) : [];
    return { room, poll, results };
}

// F9 : uniquement les participants de cette salle et les animateurs autorisés.
function sendPoll(room: string) {
    const state = getPollState(room);
    io.to(room).emit("poll:state", state);
    admin.emit("poll:state", state);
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
        socket.emit("poll:state", getPollState(room)); // F7 : arrivée en cours de sondage.
    });

    socket.on("room:leave", () => {
        if (!participant.room) return;
        const oldRoom = participant.room;
        socket.leave(oldRoom);
        participant.room = null;
        socket.emit("room:joined", null);
        sendMembers(oldRoom);
    });

    // F8 et F10 : chaque demande reçoit une réponse directe (acknowledgement).
    socket.on("poll:vote", (data, reply) => {
        if (typeof reply !== "function") return;
        if (typeof data !== "object" || data === null ||
            !("pollId" in data) || !("choice" in data) ||
            typeof data.pollId !== "number" || typeof data.choice !== "string") {
            reply({ ok: false, message: "Vote invalide." });
            return;
        }

        const poll = polls.find((poll) => poll.id === data.pollId);
        if (!poll) {
            reply({ ok: false, message: "Sondage inconnu." });
            return;
        }
        if (!poll.open) {
            reply({ ok: false, message: "Ce sondage est clos." });
            return;
        }
        if (participant.room !== poll.room) {
            reply({ ok: false, message: "Vous n'êtes pas dans cette salle." });
            return;
        }
        if (!poll.choices.includes(data.choice)) {
            reply({ ok: false, message: "Ce choix n'existe pas." });
            return;
        }
        if (votes.some((vote) => vote.pollId === poll.id && vote.pseudo === participant.pseudo)) {
            reply({ ok: false, message: "Vous avez déjà voté." });
            return;
        }

        votes.push({ pollId: poll.id, pseudo: participant.pseudo, choice: data.choice });
        reply({ ok: true, message: "Vote accepté." });
        sendPoll(poll.room);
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

admin.on("connection", (socket) => {
    socket.emit("admin:ready", ROOMS);
    ROOMS.forEach((room) => socket.emit("poll:state", getPollState(room)));

    // F5 : une salle connue, une question, 2 à 4 choix distincts et non vides.
    socket.on("poll:open", (data, reply) => {
        if (typeof reply !== "function") return;
        if (typeof data !== "object" || data === null ||
            !("room" in data) || !("question" in data) || !("choices" in data)) {
            reply({ ok: false, message: "Sondage invalide." });
            return;
        }
        if (typeof data.room !== "string" || !ROOMS.includes(data.room)) {
            reply({ ok: false, message: "Salle inconnue." });
            return;
        }
        if (typeof data.question !== "string" || data.question.trim() === "") {
            reply({ ok: false, message: "La question est obligatoire." });
            return;
        }
        if (!Array.isArray(data.choices) || data.choices.length < 2 || data.choices.length > 4) {
            reply({ ok: false, message: "Il faut entre 2 et 4 choix." });
            return;
        }

        const rawChoices: unknown[] = data.choices;
        const choices: string[] = [];
        for (const choice of rawChoices) {
            if (typeof choice !== "string" || choice.trim() === "") {
                reply({ ok: false, message: "Chaque choix doit être un texte non vide." });
                return;
            }
            choices.push(choice.trim());
        }
        if (new Set(choices).size !== choices.length) {
            reply({ ok: false, message: "Les choix doivent être différents." });
            return;
        }
        if (getPollState(data.room).poll?.open) {
            reply({ ok: false, message: "Un sondage est déjà ouvert dans cette salle." });
            return;
        }

        polls.push({
            id: nextPollId++, room: data.room, question: data.question.trim(), choices, open: true,
        });
        reply({ ok: true, message: "Sondage ouvert." });
        sendPoll(data.room);
    });

    // F6 : fermer le sondage et diffuser les résultats finaux.
    socket.on("poll:close", (room, reply) => {
        if (typeof reply !== "function") return;
        if (typeof room !== "string" || !ROOMS.includes(room)) {
            reply({ ok: false, message: "Salle inconnue." });
            return;
        }
        const poll = getPollState(room).poll;
        if (!poll || !poll.open) {
            reply({ ok: false, message: "Aucun sondage ouvert dans cette salle." });
            return;
        }
        poll.open = false;
        reply({ ok: true, message: "Sondage clos." });
        sendPoll(room);
    });
});

server.listen(4000, "0.0.0.0", () => {
    console.log("Serveur Socket.IO sur le port 4000");
});
