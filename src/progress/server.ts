// src/progress/server.ts

import 'dotenv/config'; // Load environment variables from .env file
import express from 'express';
import cors from 'cors';
import { v4 as uuidv4 } from 'uuid';
import { createConsumer, runConsumer } from '../common/kafka';
import { updateProgressStats, getProgressSummary, resetProgressStats, addSseClient, removeSseClient } from './services/progressService';
import { ProgressMessage } from '../common/types';

const app = express();
const port = process.env.PROGRESS_PORT || 8081;

const PROGRESS_TOPIC = 'progress';
const PROGRESS_CONSUMER_GROUP_ID = 'progress-service-group';

// Middleware
app.use(cors()); // Enable CORS for frontend interaction
app.use(express.json()); // For parsing application/json

// --- Kafka Consumer for Progress Topic ---
async function startProgressConsumer() {
    console.log('[Progress Service] Attempting to start Kafka consumer...');
    try {
        const consumer = await createConsumer(PROGRESS_CONSUMER_GROUP_ID, [PROGRESS_TOPIC]);

        await runConsumer(consumer, async ({ topic, partition, message }) => {
            if (!message.value) {
                console.warn(`[Progress Service] Received message with no value from topic ${topic}, partition ${partition}, offset ${message.offset}`);
                return;
            }

            let progressMessage: ProgressMessage;
            try {
                progressMessage = JSON.parse(message.value.toString()) as ProgressMessage;
                updateProgressStats(progressMessage); // Update in-memory stats
            } catch (error) {
                console.error(`[Progress Service] Failed to parse progress message from Kafka: ${error}`);
                return;
            }
        });

        console.log('[Progress Service] Kafka consumer is running and listening for progress updates.');
    } catch (error) {
        console.error('[Progress Service] FATAL ERROR: Failed to start Kafka consumer:', error);
        process.exit(1);
    }
}

// --- HTTP API Routes ---

// Health check endpoint
app.get('/health', (req, res) => {
    res.status(200).send('Progress service is healthy');
});

// Get current progress summary (snapshot)
app.get('/progress', (req, res) => {
    res.json(getProgressSummary());
});

// SSE endpoint for real-time progress updates
app.get('/progress/stream', (req, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('Access-Control-Allow-Origin', '*'); // Allow all origins for POC

    const clientId = uuidv4();
    addSseClient(clientId, res);

    req.on('close', () => {
        removeSseClient(clientId);
        res.end();
        console.log(`[Progress Service] Client ${clientId} disconnected.`);
    });

    console.log(`[Progress Service] New SSE client connected: ${clientId}`);
});

// Reset progress statistics
app.post('/progress/reset', (req, res) => {
    resetProgressStats();
    res.status(200).send('Progress statistics reset.');
});

// Start the service
app.listen(port, async () => {
    console.log(`Progress service running on http://localhost:${port}`);
    console.log(`SSE Stream available at http://localhost:${port}/progress/stream`);
    await startProgressConsumer(); // Start Kafka consumer when server starts
});