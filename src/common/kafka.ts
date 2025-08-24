// src/common/kafka.ts

import { Kafka, Producer, Consumer, EachMessagePayload, Message } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';
import { ProgressMessage, FileUploadStatus } from './types';

const KAFKA_BROKER = process.env.KAFKA_BROKER_URL || 'localhost:9094';

const kafka = new Kafka({
    clientId: 'data-pipeline',
    brokers: [KAFKA_BROKER],
});

let producerInstance: Producer | null = null;

// Function to create a producer instance (singleton pattern for efficiency)
export async function createProducer(): Promise<Producer> {
    if (!producerInstance) {
        producerInstance = kafka.producer();
        await producerInstance.connect();
        console.log(`Kafka Producer connected to ${KAFKA_BROKER}`);
    }
    return producerInstance;
}

// Function to create a consumer instance
export async function createConsumer(groupId: string, topics: string[]): Promise<Consumer> {
    const consumer = kafka.consumer({ groupId });
    await consumer.connect();
    await consumer.subscribe({ topics, fromBeginning: true });
    console.log(`Kafka Consumer for group '${groupId}' subscribed to topics: ${topics.join(', ')}`);
    return consumer;
}

/**
 * Sends a single message to a Kafka topic.
 * @param topic The Kafka topic to send to.
 * @param key The message key.
 * @param payload The message payload (JSON-serializable or Buffer).
 */
export async function sendMessage<T>(
    topic: string,
    key: string,
    payload: T | Buffer
): Promise<void> {
    const producer = await createProducer();
    try {
        await producer.send({
            topic,
            messages: [{
                key: key,
                value: payload instanceof Buffer ? payload : JSON.stringify(payload),
            }],
        });
        // console.log(`[Kafka] Single message sent to topic '${topic}' with key '${key}'`);
    } catch (error) {
        console.error(`[Kafka] Error sending single message to topic '${topic}':`, error);
        throw error;
    }
}

/**
 * Sends an array of messages as a single batch to a Kafka topic.
 * @param topic The Kafka topic to send to.
 * @param messages An array of KafkaJS Message objects.
 */
export async function sendBatchMessages(
    topic: string,
    messages: Message[]
): Promise<void> {
    if (messages.length === 0) return;
    const producer = await createProducer();
    try {
        await producer.send({
            topic,
            messages: messages,
        });
        console.log(`[Kafka] Batch of ${messages.length} messages sent to topic '${topic}'`);
    } catch (error) {
        console.error(`[Kafka] Error sending batch of ${messages.length} messages to topic '${topic}':`, error);
        throw error;
    }
}


// Function to send a progress message (always JSON for human readability in UI)
export async function sendProgress(
    originalMessageId: string,
    sourceId: string,
    jobId: string,
    batchId: string,
    rowNumber: number,
    sourceFile: string,
    status: FileUploadStatus,
    message?: string
): Promise<void> {
    const progressMsg: ProgressMessage = {
        id: uuidv4(),
        originalMessageId,
        sourceId,
        jobId,
        batchId,
        rowNumber,
        sourceFile,
        status,
        message,
        timestamp: new Date().toISOString(),
    };
    await sendMessage('progress', progressMsg.id, progressMsg as any);
}

// A generic message processing loop for consumers
export async function runConsumer(
    consumer: Consumer,
    processMessage: (payload: EachMessagePayload) => Promise<void>
) {
    await consumer.run({
        eachMessage: async (payload) => {
            try {
                await processMessage(payload);
            } catch (error) {
                console.error(`Error processing message from topic ${payload.topic} partition ${payload.partition} offset ${payload.message.offset}:`, error);
                // In a production system, you might send this to a dead-letter queue
            }
        },
    });
}
