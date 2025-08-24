// src/validator/services/sourceDefinitionService.ts

import { SourceDefinition, SourceType, ZodSourceSchema } from '../../common/types';

// --- DUMMY DATA FOR POC ---
// In a real system, these would be fetched from your context-provider service
const DUMMY_ORG_ID = 'e11d0a2f-1e7a-4c22-b8b8-3f3c4c5e6d7a'; // Must match Producer's dummy orgId

const DUMMY_SOURCE_DEFINITIONS: Map<string, SourceDefinition> = new Map();

// Add the dummy source definition used by the Producer
DUMMY_SOURCE_DEFINITIONS.set('a1b2c3d4-e5f6-7890-1234-567890abcdef', {
    orgId: DUMMY_ORG_ID,
    id: 'a1b2c3d4-e5f6-7890-1234-567890abcdef',
    label: 'Employee Data Upload',
    fileType: 'csv',
    schema: { // This schema will be used for validation
        type: 'object',
        properties: {
            id: { type: 'string', required: true, nullable: false, description: 'Employee ID' },
            name: { type: 'string', required: true, nullable: false, description: 'Employee Name', validation: { minLength: 1 } },
            email: { type: 'string', required: true, nullable: false, description: 'Employee Email', validation: { pattern: '^[\\w-\\.]+@([\\w-]+\\.)+[\\w-]{2,4}$' } },
            age: { type: 'integer', required: true, nullable: false, description: 'Employee Age', validation: { min: 18, max: 99 } },
            department: { type: 'string', required: true, nullable: false, description: 'Department' },
            salary: { type: 'number', required: true, nullable: false, description: 'Salary', validation: { min: 0 } },
            hire_date: { type: 'string', required: true, nullable: false, description: 'Hire Date' },
            status: { type: 'string', required: true, nullable: false, description: 'Employment Status' },
        },
    },
    uniqueCols: ['id'],
    orderCols: ['id'],
    createdDate: new Date().toISOString(),
    updatedDate: new Date().toISOString(),
});

// You can add more dummy source definitions here if needed for testing different schemas

/**
 * Fetches a SourceDefinition by its ID.
 * In a real application, this would query a database or another microservice.
 * For POC, it uses an in-memory map.
 * @param sourceId The ID of the source definition.
 * @returns The SourceDefinition or undefined if not found.
 */
export async function getSourceDefinition(sourceId: string): Promise<SourceDefinition | undefined> {
    // Simulate async operation
    await new Promise(resolve => setTimeout(resolve, 50)); // Small delay
    return DUMMY_SOURCE_DEFINITIONS.get(sourceId);
}

/**
 * Clears all in-memory source definitions. For testing/cleanup.
 */
export function clearSourceDefinitions(): void {
    DUMMY_SOURCE_DEFINITIONS.clear();
    console.log("[SourceDefinitionService] All in-memory source definitions cleared.");
}

// Re-add the dummy source definitions after clearing if needed for re-runs
export function initializeDummySourceDefinitions(): void {
    DUMMY_SOURCE_DEFINITIONS.set('a1b2c3d4-e5f6-7890-1234-567890abcdef', {
        orgId: DUMMY_ORG_ID,
        id: 'a1b2c3d4-e5f6-7890-1234-567890abcdef',
        label: 'Employee Data Upload',
        fileType: 'csv',
        schema: {
            type: 'object',
            properties: {
                id: { type: 'string', required: true, nullable: false, description: 'Employee ID' },
                name: { type: 'string', required: true, nullable: false, description: 'Employee Name', validation: { minLength: 1 } },
                email: { type: 'string', required: true, nullable: false, description: 'Employee Email', validation: { pattern: '^[\\w-\\.]+@([\\w-]+\\.)+[\\w-]{2,4}$' } },
                age: { type: 'integer', required: true, nullable: false, description: 'Employee Age', validation: { min: 18, max: 99 } },
                department: { type: 'string', required: true, nullable: false, description: 'Department' },
                salary: { type: 'number', required: true, nullable: false, description: 'Salary', validation: { min: 0 } },
                hire_date: { type: 'string', required: true, nullable: false, description: 'Hire Date' },
                status: { type: 'string', required: true, nullable: false, description: 'Employment Status' },
            },
        },
        uniqueCols: ['id'],
        orderCols: ['id'],
        createdDate: new Date().toISOString(),
        updatedDate: new Date().toISOString(),
    });
    console.log("[SourceDefinitionService] Dummy source definitions re-initialized.");
}

// Call this once to ensure definitions are present on startup
initializeDummySourceDefinitions();