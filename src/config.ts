import dotenv from "dotenv";

dotenv.config();

function requireEnv(name: string): string {
    const value = process.env[name];
    if (!value) {
        throw new Error(`Variable d'environnement manquante : ${name}`);
    }
    return value;
}

const config = {
    cryptocompare: {
        apiKey: requireEnv("CRYPTOCOMPARE_API_KEY"),
        // URL WebSocket v2 de CryptoCompare (format streamer) :contentReference[oaicite:0]{index=0}
        baseUrl: "wss://streamer.cryptocompare.com/v2"
    },
    cryptoPair: {
        base: process.env.CRYPTO_BASE || "SOL",
        quote: process.env.CRYPTO_QUOTE || "USD"
    },
    kafka: {
        brokers: (process.env.KAFKA_BROKERS || "kafka:9092").split(","),
        clientId: process.env.KAFKA_CLIENT_ID || "crypto-scrapper",
        topic: process.env.KAFKA_TOPIC || "crypto_prices"
    },
    logLevel: (process.env.LOG_LEVEL || "info").toLowerCase()
};

export default config;
