// src/validator/server.ts

import 'dotenv/config'; // Load environment variables from .env file
import { createConsumer, sendMessage, runConsumer, sendProgress } from '../common/kafka';
import {
    FileUploadStatus,
    SourceDefinition,
} from '../common/types';
import { getSourceDefinition } from './services/sourceDefinitionService';
import { z } from 'zod'; // Import Zod for validation
import { v4 as uuidv4 } from 'uuid';

// Import generated Protobuf messages
import { InjectionMessage as ProtoInjectionMessage } from '../generated/proto/injection_message';
import { ValidatedMessage as ProtoValidatedMessage } from '../generated/proto/validated_message';
import { InvalidMessage as ProtoInvalidMessage } from '../generated/proto/invalid_message';

const CONVERTED_INJECTION_TOPIC = 'converted_injection';
const VALID_ROW_TOPIC = 'valid_row';
const INVALID_ROW_TOPIC = 'invalid_row';
const VALIDATOR_GROUP_ID = 'validator-group';

async function startValidatorService() {
    console.log('[Validator] Starting Validator Service...');

    const consumer = await createConsumer(VALIDATOR_GROUP_ID, [CONVERTED_INJECTION_TOPIC]);

    await runConsumer(consumer, async ({ topic, partition, message }) => {
        if (!message.value) {
            console.warn(`[Validator] Received message with no value from topic ${topic}, partition ${partition}, offset ${message.offset}`);
            return;
        }

        let protoInjectionMessage: ProtoInjectionMessage;
        try {
            // 1. Deserialize Protobuf from converted_injection topic
            protoInjectionMessage = ProtoInjectionMessage.decode(message.value);
            // --- CRITICAL LOG FOR DEBUGGING ---
            console.log(`[Validator] Decoded Protobuf message: ${JSON.stringify(protoInjectionMessage)}`);
            // --- END CRITICAL LOG ---
            console.log(`[Validator] Processing Protobuf message for file: ${protoInjectionMessage.sourceFile}, row: ${protoInjectionMessage.rowNumber}`);
        } catch (error) {
            console.error(`[Validator] CRITICAL ERROR: Failed to decode Protobuf message from Kafka: ${error}`);
            // Send a FAILED progress update with as much info as possible
            await sendProgress(
                message.key?.toString() || 'unknown_id',
                'unknown_source', // Cannot get sourceId if decoding failed
                'unknown_job',
                'unknown_batch',
                0, // Default row number
                'unknown_file',
                FileUploadStatus.FAILED,
                `Failed to decode Protobuf: ${error instanceof Error ? error.message : String(error)}`
            );
            return; // Cannot proceed if decoding fails
        }

        const { id, jobId, batchId, headers } = protoInjectionMessage;

        // Defensive checks for critical fields after decoding
        const sourceId = protoInjectionMessage.sourceId || 'unknown_source';
        const sourceFile = protoInjectionMessage.sourceFile || 'unknown_file';
        const rowNumber = protoInjectionMessage.rowNumber || 0; // Default to 0 if missing

        // Reconstruct 'data' object from Protobuf's typed maps for Zod validation
        const dataFromProto: Record<string, string | number | boolean | null> = {};
        Object.assign(dataFromProto, protoInjectionMessage.dataString);
        for (const key in protoInjectionMessage.dataInt32) {
            dataFromProto[key] = protoInjectionMessage.dataInt32[key];
        }
        for (const key in protoInjectionMessage.dataFloat) {
            dataFromProto[key] = protoInjectionMessage.dataFloat[key];
        }
        for (const key in protoInjectionMessage.dataBool) {
            dataFromProto[key] = protoInjectionMessage.dataBool[key];
        }

        // 2. Fetch SourceDefinition
        const sourceDefinition = await getSourceDefinition(sourceId);
        if (!sourceDefinition) {
            const errorMsg = `Source Definition not found for ID: ${sourceId}. Cannot validate row.`;
            console.error(`[Validator] ${errorMsg}`);
            await sendInvalidMessageProto(
                id, sourceId, jobId, batchId, rowNumber, dataFromProto, headers, sourceFile, errorMsg
            );
            return;
        }

        // --- Data Type Conversion for Zod Validation ---
        const dataForZodValidation: Record<string, any> = {};
        for (const key in dataFromProto) {
            if (Object.prototype.hasOwnProperty.call(dataFromProto, key)) {
                const propSchema = sourceDefinition.schema.properties[key];
                let value = dataFromProto[key];

                if (propSchema) {
                    switch (propSchema.type) {
                        case 'integer':
                            value = parseInt(String(value), 10);
                            if (isNaN(value)) value = null;
                            break;
                        case 'number':
                            value = parseFloat(String(value));
                            if (isNaN(value)) value = null;
                            break;
                        case 'boolean':
                            value = (String(value).toLowerCase() === 'true' || String(value) === '1');
                            break;
                        case 'string':
                        default:
                            value = String(value);
                            break;
                    }
                }
                dataForZodValidation[key] = value;
            }
        }

        // 3. Build Zod Schema Dynamically for Validation
        const dynamicSchemaProperties: { [key: string]: z.ZodTypeAny } = {};
        for (const propName in sourceDefinition.schema.properties) {
            const propSchema = sourceDefinition.schema.properties[propName];
            let zodType: z.ZodTypeAny;

            switch (propSchema.type) {
                case 'string': zodType = z.string(); break;
                case 'integer': zodType = z.number().int(); break;
                case 'number': zodType = z.number(); break;
                case 'boolean': zodType = z.boolean(); break;
                default: zodType = z.any();
            }

            if (!propSchema.nullable) {
                zodType = zodType.refine(val => val !== null, { message: "Value cannot be null" });
            }
            if (!propSchema.required) {
                zodType = zodType.optional();
            }

            if (propSchema.validation) {
                if (propSchema.type === 'string') {
                    if (propSchema.validation.minLength !== undefined) zodType = (zodType as z.ZodString).min(propSchema.validation.minLength);
                    if (propSchema.validation.maxLength !== undefined) zodType = (zodType as z.ZodString).max(propSchema.validation.maxLength);
                    if (propSchema.validation.pattern !== undefined) zodType = (zodType as z.ZodString).regex(new RegExp(propSchema.validation.pattern));
                    if (propSchema.validation.enum !== undefined) zodType = (zodType as z.ZodString).refine(val => propSchema.validation!.enum!.includes(val), { message: `Value must be one of: ${propSchema.validation!.enum!.join(', ')}` });
                } else if (propSchema.type === 'integer' || propSchema.type === 'number') {
                    if (propSchema.validation.min !== undefined) zodType = (zodType as z.ZodNumber).min(propSchema.validation.min);
                    if (propSchema.validation.max !== undefined) zodType = (zodType as z.ZodNumber).max(propSchema.validation.max);
                }
            }
            dynamicSchemaProperties[propName] = zodType;
        }

        const rowZodSchema = z.object(dynamicSchemaProperties);
        const validationResult = rowZodSchema.safeParse(dataForZodValidation);

        if (validationResult.success) {
            console.log(`[Validator] Row ${rowNumber} from ${sourceFile} is VALID.`);

            const protoValidatedMessage: ProtoValidatedMessage = {
                id: uuidv4(),
                originalId: id,
                sourceId,
                jobId,
                batchId,
                rowNumber,
                dataString: {},
                dataInt32: {},
                dataFloat: {},
                dataBool: {},
                headers,
                sourceFile,
                validatedAt: new Date(),
            };

            for (const key in validationResult.data) {
                if (Object.prototype.hasOwnProperty.call(validationResult.data, key)) {
                    const value = validationResult.data[key];
                    if (typeof value === 'string') {
                        protoValidatedMessage.dataString[key] = value;
                    } else if (typeof value === 'number' && Number.isInteger(value)) {
                        protoValidatedMessage.dataInt32[key] = value;
                    } else if (typeof value === 'number') {
                        protoValidatedMessage.dataFloat[key] = value;
                    } else if (typeof value === 'boolean') {
                        protoValidatedMessage.dataBool[key] = value;
                    }
                }
            }

            const encodedPayload = ProtoValidatedMessage.encode(protoValidatedMessage).finish();
            await sendMessage(VALID_ROW_TOPIC, protoValidatedMessage.id, encodedPayload);
            await sendProgress(
                id, sourceId, jobId, batchId, rowNumber, sourceFile, FileUploadStatus.VALIDATED,
                `Row ${rowNumber} validated successfully (Protobuf).`
            );
        } else {
            const errors = validationResult.error.errors.map(err => `${err.path.join('.')}: ${err.message}`).join('; ');
            console.warn(`[Validator] Row ${rowNumber} from ${sourceFile} is INVALID: ${errors}.`);

            await sendInvalidMessageProto(
                id, sourceId, jobId, batchId, rowNumber, dataFromProto, headers, sourceFile, errors
            );
        }
    });

    console.log('[Validator] Validator Service is running and listening for messages.');
}

// Helper function to send Protobuf InvalidMessage
async function sendInvalidMessageProto(
    originalId: string, sourceId: string, jobId: string, batchId: string,
    rowNumber: number, data: Record<string, string | number | boolean | null>,
    headers: string[], sourceFile: string, error: string
) {
    const protoInvalidMessage: ProtoInvalidMessage = {
        id: uuidv4(),
        originalId,
        sourceId,
        jobId,
        batchId,
        rowNumber,
        dataString: {},
        headers,
        sourceFile,
        error,
        validatedAt: new Date(),
    };

    for (const key in data) {
        if (Object.prototype.hasOwnProperty.call(data, key)) {
            protoInvalidMessage.dataString[key] = String(data[key]);
        }
    }

    const encodedPayload = ProtoInvalidMessage.encode(protoInvalidMessage).finish();
    await sendMessage(INVALID_ROW_TOPIC, protoInvalidMessage.id, encodedPayload);
    await sendProgress(
        originalId, sourceId, jobId, batchId, rowNumber, sourceFile, FileUploadStatus.VALIDATION_FAILED,
        `Row ${rowNumber} validation failed (Protobuf): ${error}`
    );
}

startValidatorService().catch(error => {
    console.error('[Validator] Fatal error in Validator Service:', error);
    process.exit(1);
});
