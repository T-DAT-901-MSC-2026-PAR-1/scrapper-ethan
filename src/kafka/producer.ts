import { Producer } from "kafkajs";

export interface CryptoQuote {
    provider: "CryptoCompare";
    channel: "CCCAGG"; // agrégation multi-exchanges
    base: string;      // ex: SOL
    quote: string;     // ex: USD
    price: number;
    raw: string;       // message brut reçu
    receivedAt: string; // ISO date
}

export async function sendQuote(
    producer: Producer,
    topic: string,
    quote: CryptoQuote
): Promise<void> {
    await producer.send({
        topic,
        messages: [
            {
                key: `${quote.base}-${quote.quote}`,
                value: JSON.stringify(quote)
            }
        ]
    });
}
