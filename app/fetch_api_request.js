import fs from 'fs';
import { sendResponseMessage } from './utils';
import { send } from 'process';

export const handleFetchApiRequest = (connection, responseMessage, buffer) => {
    const clientLength=buffer.subarray(12, 14);
    const clientLengthValue= clientLength.readInt16BE();
    const throttleTime = buffer.from([0,0,0,0])
    const errorCode = buffer.from([0,0])
    let responses = Buffer.from([1])
    const tagBuffer = Buffer.from([0]);

    const sessionIdIndex =clientLengthValue+28;
    const sessionId = buffer.subarray(sessionIdIndex, sessionIdIndex + 4);
    const _sessionEpoch=buffer.subarray(sessionIdIndex + 4, sessionIdIndex + 8);
    const topicArrayLength = buffer.subarray(
        sessionIdIndex+8,
        sessionIdIndex + 9,
    );

    let topicIndex= sessionIdIndex + 9;
    if(topicArrayLength.readInt8()>1){
        const topics = new Array(topicArrayLength.readInt8()-1)
            .fill(0)
            .map((_)=>{
                const topicId = buffer.subarray(topicIndex, topicIndex + 16);
                topicIndex+=16;

                const logFile = fs.readFileSync(
                    `/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log`,
                );
                const logFileIndex = logFile.indexOf(topicId);
                let partitionError = Buffer.from([0, 100]);
                let topicName="";

                if(logFileIndex !==-1){
                    partitionError = Buffer.from([0, 0]);
                    topicName = logFile.subarray(logFileIndex - 3, logFileIndex);
                }

                const partitionArrayIndex = topicIndex;
                const partitionLength = buffer.subarray(
                    partitionArrayIndex,
                    partitionArrayIndex + 1,
                );
                const partitionIndex = buffer.subarray(
                    partitionArrayIndex + 1,
                    partitionArrayIndex + 5,
                );

                const highWaterMark = buffer.from(new Array(8).fill(0));
                const last_stable_offset = buffer.from(new Array(8).fill(0));
                const log_start_offset = buffer.from(new Array(8).fill(0));
                const abortedTransactions = Buffer.from([0]);
                const prefferedReadReplica = Buffer.from([0, 0, 0, 0]);
                const recordBatch=
                logFileIndex===-1?Buffer.from([0]):readfromFileBuffer(topicName.toString(),partitionIndex);

                console.log("recordBatch",recordBatch);
                const partitionArraybuffer = Buffer.concat([
                    partitionLength,
                    partitionIndex,
                    partitionError,
                    highWaterMark,
                    last_stable_offset,
                    log_start_offset,
                    abortedTransactions,
                    prefferedReadReplica,
                    recordBatch,
                    tagBuffer,
                ]);
                return Buffer.concat([
                    topicId,
                    partitionArraybuffer,
                    tagBuffer,
                ]);
            });
            responses = Buffer.concat([
                topicArrayLength,
                ...topics,]);
            }
            let fetchRequestResponses={
                correlationId: responseMessage.correlationId,
                responseHeaderTagbuffer: tagBuffer,
                throttleTime,
                errorCode,
                sessionId,
                responses,
                tagBuffer,
            };

            const messageSizeBuffer = Buffer.alloc(4);
            messageSizeBuffer.writeInt32BE([
                Buffer.concat(Object.values(fetchRequestResponses)).length,
            ]);
            fetchRequestResponses={
                messageSize:messageSizeBuffer,
                ...fetchRequestResponses,
            }
            sendResponseMessage(
                connection,
                fetchRequestResponses,
            );  
    };

    const readfromFileBuffer = (topicName, partitionIndex) => {
        const topicFile = fs.readFileSync(
            `/tmp/kraft-combined-logs/${topicName}-${partitionIndex.readInt32BE()}/00000000000000000000.log`,
        );

        console.log("topicFile", topicFile);
        return Buffer.concat([Buffer.from([2]),topicFile]);
    }