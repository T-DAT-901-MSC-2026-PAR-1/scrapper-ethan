import config from "./config";
import { ensureTopicExists, createProducerWithRetry } from "./kafka/kafkaClient";
import { CryptoCompareStream } from "./streams/cryptocompareStream";

async function main() {
    console.log("=== Crypto WebSocket Scrapper (SOL/USD par défaut) ===");
    console.log(
        `Paire configurée : ${config.cryptoPair.base}/${config.cryptoPair.quote}`
    );
    console.log(`Kafka brokers   : ${config.kafka.brokers.join(", ")}`);
    console.log(`Kafka topic     : ${config.kafka.topic}`);

    // S'assurer que le topic existe
    await ensureTopicExists(config.kafka.topic);

    // Producteur Kafka avec retry
    const producer = await createProducerWithRetry();

    // Lancer le stream CryptoCompare
    const stream = new CryptoCompareStream(producer);
    stream.start();

    // Gestion du shutdown propre
    const shutdown = async () => {
        console.log("\n[MAIN] Arrêt demandé, fermeture propre…");
        try {
            await producer.disconnect();
        } catch (err) {
            console.error("[MAIN] Erreur à la déconnexion du producteur :", err);
        }
        process.exit(0);
    };

    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);
}

main().catch((err) => {
    console.error("[MAIN] Erreur fatale :", err);
    process.exit(1);
});
