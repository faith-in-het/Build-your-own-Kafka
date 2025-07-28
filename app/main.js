import { log } from "console";
import { connect } from "http2";
import net from "net";

const toBufferFromInt8=(value) => Buffer.from([value]);
const toBufferFromInt16BE=(value) => {
  const buffer = Buffer.alloc(2);
  buffer.writeInt16BE(value, 0);
  return buffer;
}
const toBufferFromInt32BE=(value) => {
  const buffer = Buffer.alloc(4);
  buffer.writeInt32BE(value, 0);
  return buffer;
}
const NULL_TAG=Buffer.from([0,0]);

const PORT =9092;
const HOST = "127.0.0.1";
const API_VERSIONS_KEY=18;

const parseRequestHeader=(data)=>({
  length:data.readInt32BE(0),
  apiKey:data.readInt16BE(4),
  apiVersion:data.readInt16BE(6),
  correlationId:data.readInt32BE(8),
  clientId:data.slice(12, data.indexOf(0, 12)).toString(),
});

const handleApiVersionRequest = (request)=>{
  const { apiKey,apiVersion, correlationId } = request;
  const header = toBufferFromInt32BE(correlationId)
  const isValidApiVersion = 0<=apiVersion && apiVersion<=4;
  const errorCode = toBufferFromInt16BE(isValidApiVersion ? 0 : 35);
  const api_key=Buffer.concat([
    toBufferFromInt8(2),  // Number of API keys (hardcoded to 2 for this example)
    toBufferFromInt16BE(apiKey),
    toBufferFromInt16BE(0), // Min version
    toBufferFromInt16BE(4),  // Max version
    toBufferFromInt16BE(API_VERSIONS_KEY), // API key for ApiVersions
    toBufferFromInt16BE(0), // Min version for ApiVersions
    toBufferFromInt16BE(4), // Max version for ApiVersions
    NULL_TAG,
  ])
  const throttleTime = toBufferFromInt32BE(0); // No throttling
  const body = Buffer.concat([errorCode, api_key, throttleTime,NULL_TAG]);
  const response = Buffer.concat([header, body]);
  const responseLength = toBufferFromInt32BE(response.length);
  return Buffer.concat([responseLength, response]);
}

const handleClientConnection = (connection) => {
  console/log("Client connected");
  connection.on("data",(data)=>{
    console.log("Received data:", data.toString("hex"));
    try{
      if(data.length<12){
        throw new Error("Recieved insuffiuent data");
      }
      const header = parseRequestHeader(data);
      console.log("Parsed request header:", header);
      if(header.apiKey === API_VERSIONS_KEY){
        console.log("Handling ApiVersions request");
        const response = handleApiVersionRequest(header);
        connection.write(response);
        console.log("Sent ApiVersions response:", response.toString("hex"));
      }else{
        console.error("Unsupported response sent:",header.apiKey);
         // In a full implementation, you'd handle other API requests or send an error response
      }
    }catch(error){
      console.error("Error handling Client data:",error);
    }
  });
  connection.on("end", () => {
    console.log("Client disconnected");
  });
};

const server = net.createServer(handleClientConnection);
server.listen(PORT, HOST, () => {
  console.log(`Server listening on ${HOST}:${PORT}`);
});

server.on("error", (error) => {
  console.error("Server error:", error);
});