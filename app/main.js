import net from "net";

const server = net.createServer((connection) => {
  // Handle connection
  const coorealtionId=7;
  const response = Buffer.from([0,0,0,0,0,0,0,coorealtionId]);
  connection.write(response)
});


 server.listen(9092, "127.0.0.1");
