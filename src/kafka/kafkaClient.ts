import { Kafka, logLevel, Admin, Producer } from "kafkajs";
import config from "../config";

function mapLogLevel(level: string): logLevel {
    switch (level) {
        case "debug":
            return logLevel.DEBUG;
        case "warn":
            return logLevel.WARN;
        case "error":
            return logLevel.ERROR;
        case "info":
        default:
            return logLevel.INFO;
    }
}

const kafka = new Kafka({
    clientId: config.kafka.clientId,
    brokers: config.kafka.brokers,
    logLevel: mapLogLevel(config.logLevel)
});

export async function ensureTopicExists(topic: string): Promise<void> {
    const admin: Admin = kafka.admin();
    await admin.connect();

    const topics = await admin.listTopics();
    if (!topics.includes(topic)) {
        console.log(`[Kafka] Création du topic ${topic}…`);
        await admin.createTopics({
            topics: [
                {
                    topic,
                    numPartitions: 3,
                    replicationFactor: 1
                }
            ]
        });
    } else {
        console.log(`[Kafka] Topic ${topic} déjà existant.`);
    }

    await admin.disconnect();
}

export async function createKafkaProducer(): Promise<Producer> {
    const producer = kafka.producer();
    await producer.connect();
    console.log("[Kafka] Producteur connecté.");
    return producer;
}

export async function createProducerWithRetry(
    maxRetries = 10,
    delayMs = 5000
): Promise<Producer> {
    let attempt = 0;
    while (true) {
        try {
            attempt++;
            console.log(`[Kafka] Connexion producteur (essai ${attempt}/${maxRetries})…`);
            return await createKafkaProducer();
        } catch (err) {
            console.error("[Kafka] Échec de connexion au producteur :", err);
            if (attempt >= maxRetries) {
                throw err;
            }
            await new Promise((resolve) => setTimeout(resolve, delayMs));
        }
    }
}
