import WebSocket from "ws";
import config from "../config";
import { Producer } from "kafkajs";
import { CryptoQuote, sendQuote } from "../kafka/producer";

const RECONNECT_DELAY_MS = 10_000;

export class CryptoCompareStream {
    private ws: WebSocket | null = null;
    private reconnectTimeout: NodeJS.Timeout | null = null;

    constructor(private producer: Producer) {}

    public start(): void {
        this.connect();
    }

    private buildUrl(): string {
        const params = new URLSearchParams({
            api_key: config.cryptocompare.apiKey,
            format: "streamer"
        });
        return `${config.cryptocompare.baseUrl}?${params.toString()}`;
    }

    private connect(): void {
        const url = this.buildUrl();
        console.log(`[WS] Connexion à ${url}…`);

        this.ws = new WebSocket(url);

        this.ws.on("open", () => {
            console.log("[WS] Connecté à CryptoCompare.");
            this.subscribePair();
        });

        this.ws.on("message", (data) => {
            this.handleMessage(data);
        });

        this.ws.on("error", (err) => {
            console.error("[WS] Erreur WebSocket :", err);
        });

        this.ws.on("close", (code, reason) => {
            console.warn(`[WS] Connexion fermée (code=${code}, reason=${reason.toString()}).`);
            this.scheduleReconnect();
        });
    }

    private scheduleReconnect(): void {
        if (this.reconnectTimeout) {
            return;
        }
        console.log(`[WS] Tentative de reconnexion dans ${RECONNECT_DELAY_MS / 1000}s…`);
        this.reconnectTimeout = setTimeout(() => {
            this.reconnectTimeout = null;
            this.connect();
        }, RECONNECT_DELAY_MS);
    }

    private subscribePair(): void {
        if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
            console.warn("[WS] Impossible de s'abonner : WebSocket non ouvert.");
            return;
        }

        const { base, quote } = config.cryptoPair;
        // '5~CCCAGG~BASE~QUOTE' : flux de prix agrégés multi-exchanges :contentReference[oaicite:2]{index=2}
        const sub = `5~CCCAGG~${base}~${quote}`;
        const payload = {
            action: "SubAdd",
            subs: [sub]
        };

        console.log(`[WS] Souscription à ${sub}…`);
        this.ws.send(JSON.stringify(payload));
    }

    private async handleMessage(raw: WebSocket.RawData): Promise<void> {
        // Les messages CryptoCompare arrivent souvent sous forme de string "type~market~fromSymbol~toSymbol~...~price" :contentReference[oaicite:3]{index=3}
        const text = typeof raw === "string" ? raw : raw.toString("utf8");

        // Certains messages sont JSON (erreurs, etc.)
        if (text.trim().startsWith("{")) {
            // tu peux logger si tu veux, mais on ignore pour l'instant
            return;
        }

        if (!text.includes("~")) return;

        const parts = text.split("~");

        // On ne garde que les messages de type 5 (CCCAGG "current aggregate")
        // format typique: 5~CCCAGG~SOL~USD~...~PRICE~...
        const messageType = parts[0];
        if (messageType !== "5") return;

        if (parts.length < 6) return;

        const market = parts[1];      // CCCAGG
        const fromSymbol = parts[2];  // SOL
        const toSymbol = parts[3];    // USD
        const priceStr = parts[5];    // prix

        const price = Number(priceStr);
        if (!Number.isFinite(price)) return;

        const quote: CryptoQuote = {
            provider: "CryptoCompare",
            channel: market as "CCCAGG",
            base: fromSymbol,
            quote: toSymbol,
            price,
            raw: text,
            receivedAt: new Date().toISOString()
        };

        try {
            await sendQuote(this.producer, config.kafka.topic, quote);
            console.log(
                `[STREAM] ${quote.base}/${quote.quote} = ${quote.price} (publié sur Kafka)`
            );
        } catch (err) {
            console.error("[STREAM] Erreur d'envoi vers Kafka :", err);
        }
    }
}
