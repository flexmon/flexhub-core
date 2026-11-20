import fs from 'fs/promises';
import path from 'path';
import { parseShardHeader, createTypedArray, decompress } from '../../../lib/packages/data-sdk/src/decoders/ShardV2Decoder.js';

const TARGET_TS = '1711152000';
const DATA_DIR = path.resolve('tests/data/e2e');

const FORMATS = [
    { name: 'MFB Standard',  dir: 'test-metrics',    file: `test_metrics-w${TARGET_TS}.shard` },
    { name: 'MFB Streaming', dir: 'streaming-metrics', file: `streaming_metrics-w${TARGET_TS}.shard` },
    { name: 'GFB Standard',  dir: 'test-tracks',    file: `test_tracks-w${TARGET_TS}.shard` },
    { name: 'GFB Streaming', dir: 'streaming-tracks', file: `streaming_tracks-w${TARGET_TS}.shard` },
    { name: 'H3F Standard',  dir: 'test-hexes',    file: `test_hexes-w${TARGET_TS}.shard` },
    { name: 'H3F Streaming', dir: 'streaming-hexes', file: `streaming_hexes-w${TARGET_TS}.shard` }
];

function printRecord(formatName, header, typeCodes, typedArrays) {
    console.log(`\\n======================================================`);
    console.log(` JS FORMAT: ${formatName}`);
    console.log(`======================================================`);
    console.log(` Dimensions: ${header.entityCount} entities x ${header.epochCount} epochs = ${header.entityCount * (header.epochCount || 1)} rows`);
    console.log(` Columns:    ${header.columnCount}\\n`);
    
    console.log(` [Record 0 Dump]`);
    
    let totalBytes = 0;
    header.entries.forEach((entry, idx) => {
        const arr = typedArrays[idx];
        const val = arr ? arr[0] : 'null';
        totalBytes += entry.decompressedLen;
        
        let typeName = typeof arr;
        if (arr && arr.constructor) typeName = arr.constructor.name;
        
        console.log(`  - ColHash(0x${entry.nameHash.toString(16).padStart(8, '0')}): ${String(val).padStart(15)}  | Type: ${typeName.padEnd(20)} | Encoded Code: 0x${entry.typeCode.toString(16).padStart(2, '0')} | Bytes: ${entry.decompressedLen}`);
    });
    
    console.log(`\\n ▷ Total Uncompressed TypedArray Payload: ${(totalBytes / 1024).toFixed(2)} KB`);
}

async function run() {
    for (const fmt of FORMATS) {
        try {
            const shardPath = path.join(DATA_DIR, fmt.dir, fmt.file);
            const buffer = await fs.readFile(shardPath);
            const arrayBuffer = buffer.buffer.slice(buffer.byteOffset, buffer.byteOffset + buffer.byteLength);
            
            const header = parseShardHeader(arrayBuffer);
            if (!header) {
                console.error(`❌ [${fmt.name}] Failed to parse SHD2 header!`);
                continue;
            }

            const typeCodes = [];
            const arrays = [];
            
            for (const entry of header.entries) {
                try {
                    const rowCount = header.entityCount * (header.epochCount || 1);
                    const compressedSlice = arrayBuffer.slice(entry.offset, entry.offset + entry.compressedLen);
                    
                    let decompressedBuffer;
                    if (entry.compressedLen < entry.decompressedLen) {
                        decompressedBuffer = await decompress(compressedSlice);
                    } else {
                        decompressedBuffer = compressedSlice;
                    }
                    
                    const typedArray = createTypedArray(entry.typeCode, decompressedBuffer, rowCount);
                    arrays.push(typedArray);
                    typeCodes.push(entry.typeCode);
                } catch (e) {
                    arrays.push(null);
                    typeCodes.push(entry.typeCode);
                    console.error(`  [!] Error mapping TypedArray for typeCode 0x${entry.typeCode.toString(16)}:`, e.message);
                }
            }
            
            printRecord(fmt.name, header, typeCodes, arrays);

        } catch (e) {
            console.error(`❌ [${fmt.name}] Fatal read error:`, e.message);
        }
    }
}

run();
