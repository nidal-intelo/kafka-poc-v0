// src/archiver/server.ts

import 'dotenv/config'; // Load environment variables
import { createConsumer, sendMessage, runConsumer, sendProgress } from '../common/kafka';
import {
    InjectionMessage as JsonInjectionMessage, // Incoming JSON type
    FileUploadStatus,
} from '../common/types';
import { InjectionMessage as ProtoInjectionMessage } from '../generated/proto/injection_message'; // Outgoing Protobuf type
import { saveToBlob } from './services/blobStorageService'; // Local blob storage simulation

const INJECTION_TOPIC = 'injection';
const CONVERTED_INJECTION_TOPIC = 'converted_injection'; // New topic for Protobuf messages
const ARCHIVER_GROUP_ID = 'archiver-group';

async function startArchiverService() {
    console.log('[Archiver] Starting Archiver/Converter Service...');

    const consumer = await createConsumer(ARCHIVER_GROUP_ID, [INJECTION_TOPIC]);

    await runConsumer(consumer, async ({ topic, partition, message }) => {
        if (!message.value) {
            console.warn(`[Archiver] Received message with no value from topic ${topic}, partition ${partition}, offset ${message.offset}`);
            return;
        }

        let jsonInjectionMessage: JsonInjectionMessage;
        try {
            jsonInjectionMessage = JSON.parse(message.value.toString()) as JsonInjectionMessage;
            console.log(`[Archiver] Incoming JSON message data: ${JSON.stringify(jsonInjectionMessage)}`);
            console.log(`[Archiver] Processing JSON message for file: ${jsonInjectionMessage.sourceFile}, row: ${jsonInjectionMessage.rowNumber}`);
        } catch (error) {
            console.error(`[Archiver] Failed to parse JSON message from Kafka: ${error}`);
            console.error(`[Archiver] Cannot send progress update - JSON parsing failed for message key: ${message.key?.toString() || 'unknown_key'}`);
            return;
        }

        const { id, sourceId, jobId, batchId, data, headers, sourceFile } = jsonInjectionMessage;

        const rowNumber = (jsonInjectionMessage.rowNumber !== undefined && jsonInjectionMessage.rowNumber !== null)
            ? jsonInjectionMessage.rowNumber
            : 0;
        const timestampStr = (jsonInjectionMessage.timestamp !== undefined && jsonInjectionMessage.timestamp !== null)
            ? jsonInjectionMessage.timestamp
            : new Date().toISOString();

        if (!id || !sourceId || !jobId || !batchId || !headers || !sourceFile) {
            const missingFieldsError = `Critical missing fields in incoming JSON message: ${JSON.stringify(jsonInjectionMessage)}`;
            console.error(`[Archiver] ${missingFieldsError}`);
            await sendProgress(
                id || 'unknown_id', sourceId || 'unknown_source', jobId || 'unknown_job', batchId || 'unknown_batch', rowNumber, sourceFile || 'unknown_file', FileUploadStatus.FAILED,
                missingFieldsError
            );
            return;
        }

        const blobPath = `${sourceId}/${jobId}/${sourceFile}/row_${rowNumber}_${id}.json`;

        let encodedProtoPayload: Buffer;
        try {
            const date = new Date(timestampStr);
            const protoInjectionMessage: ProtoInjectionMessage = {
                id,
                sourceId,
                jobId,
                batchId,
                rowNumber: rowNumber,
                dataString: {},
                dataInt32: {},
                dataFloat: {},
                dataBool: {},
                headers,
                sourceFile,
                // --- FIX: Directly assign the JavaScript Date object.
                // The `ts-proto` generated `encode` method will handle the internal conversion. ---
                timestamp: date,
                // --- END FIX ---
            };

            for (const key in data) {
                if (Object.prototype.hasOwnProperty.call(data, key)) {
                    const value = data[key];

                    if (value === null || value === undefined) {
                        continue;
                    }

                    if (typeof value === 'boolean') {
                        protoInjectionMessage.dataBool[key] = value;
                    } else if (typeof value === 'number') {
                        if (Number.isInteger(value)) {
                            protoInjectionMessage.dataInt32[key] = value;
                        } else {
                            protoInjectionMessage.dataFloat[key] = value;
                        }
                    } else if (typeof value === 'string') {
                        const numValue = parseFloat(value);
                        if (!isNaN(numValue) && String(numValue) === value) {
                            if (Number.isInteger(numValue)) {
                                protoInjectionMessage.dataInt32[key] = numValue;
                            } else {
                                protoInjectionMessage.dataFloat[key] = numValue;
                            }
                        } else if (value.toLowerCase() === 'true' || value.toLowerCase() === 'false') {
                            protoInjectionMessage.dataBool[key] = (value.toLowerCase() === 'true');
                        } else {
                            protoInjectionMessage.dataString[key] = value;
                        }
                    } else {
                        console.warn(`[Archiver] Unexpected data type for key '${key}' in row ${rowNumber}. Stringifying.`);
                        protoInjectionMessage.dataString[key] = JSON.stringify(value);
                    }
                }
            }
            // --- FIX: Explicitly cast the Uint8Array to Buffer ---
            encodedProtoPayload = ProtoInjectionMessage.encode(protoInjectionMessage).finish() as Buffer;
            // --- END FIX ---
            console.log(`[Archiver] Protobuf encoding successful for row ${rowNumber}. Payload size: ${encodedProtoPayload.length} bytes.`);
        } catch (error) {
            console.error(`[Archiver] CRITICAL ERROR: Protobuf encoding failed for row ${rowNumber} of ${sourceFile}:`, error);
            await sendProgress(
                id, sourceId, jobId, batchId, rowNumber, sourceFile, FileUploadStatus.FAILED,
                `Protobuf encoding failed: ${error instanceof Error ? error.message : String(error)}`
            );
            return;
        }

        const blobSavePromise = saveToBlob(blobPath, JSON.stringify(jsonInjectionMessage, null, 2))
            .then(() => console.log(`[Archiver] Blob save successful for row ${rowNumber}.`))
            .catch(error => {
                console.error(`[Archiver] CRITICAL ERROR: Blob save failed for row ${rowNumber} of ${sourceFile}:`, error);
                throw new Error(`Blob save failed: ${error.message}`);
            });

        const kafkaSendPromise = sendMessage(CONVERTED_INJECTION_TOPIC, id, encodedProtoPayload)
            .then(() => console.log(`[Archiver] Kafka send to ${CONVERTED_INJECTION_TOPIC} successful for row ${rowNumber}.`))
            .catch(error => {
                console.error(`[Archiver] CRITICAL ERROR: Kafka send to ${CONVERTED_INJECTION_TOPIC} failed for row ${rowNumber} of ${sourceFile}:`, error);
                throw new Error(`Kafka send failed: ${error.message}`);
            });

        const progressSendPromise = sendProgress(
            id, sourceId, jobId, batchId, rowNumber, sourceFile, FileUploadStatus.ARCHIVED,
            `Row ${rowNumber} archived and converted.`
        )
            .then(() => console.log(`[Archiver] Progress update successful for row ${rowNumber}.`))
            .catch(error => {
                console.error(`[Archiver] CRITICAL ERROR: Progress send failed for row ${rowNumber} of ${sourceFile}:`, error);
                throw new Error(`Progress send failed: ${error.message}`);
            });

        try {
            await Promise.all([blobSavePromise, kafkaSendPromise, progressSendPromise]);
            console.log(`[Archiver] All concurrent operations completed successfully for row ${rowNumber} from ${sourceFile}.`);
        } catch (error) {
            console.error(`[Archiver] CRITICAL ERROR: One or more concurrent operations failed for row ${rowNumber} of ${sourceFile}:`, error);
            await sendProgress(
                id, sourceId, jobId, batchId, rowNumber, sourceFile, FileUploadStatus.FAILED,
                `Archiving/Conversion/Send failed: ${error instanceof Error ? error.message : String(error)}`
            );
        }
    });

    console.log('[Archiver] Archiver/Converter Service is running and listening for messages.');
}

startArchiverService().catch(error => {
    console.error('[Archiver] Fatal error in Archiver/Converter Service:', error);
    process.exit(1);
});
