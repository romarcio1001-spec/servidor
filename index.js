const WebSocket = require('ws');

const port = 8080;
const host = '0.0.0.0'; // Escuta em todas as interfaces (permite acesso remoto)

const RTC = new WebSocket.Server({ port, host });

RTC.on('listening', () => {
  console.log('WebRTC Signaling Server listening on port', port);
});

/** @type {Map<string, Set<WebSocket>>} */
const rooms = new Map();

/** @type {Map<string, WebSocket>} */
const streamers = new Map(); // streamId -> streamer socket

function id() {
  return ++id.last;
}
id.last = 0;

RTC.on('connection', (socket, request) => {
  let room = request.url && request.url.substr(1);
  if (!room) {
    return socket.close();
  }

  socket.id = id();
  const [streamId, role] = room.split('_'); // room format: streamId_role (streamer or viewer)
  
  if (!streamId) {
    return socket.close();
  }

  // Adicionar à sala
  if (rooms.has(room)) {
    rooms.get(room).add(socket);
  } else {
    rooms.set(room, new Set([socket]));
  }

  // Se for streamer, registrar
  if (role === 'streamer') {
    streamers.set(streamId, socket);
    console.log(`[STREAMER] WebSocket ${socket.id} connected for stream: ${streamId}`);
  } else {
    console.log(`[VIEWER] WebSocket ${socket.id} connected for stream: ${streamId}`);
  }

  socket.on('message', data => {
    try {
      const message = JSON.parse(data);
      
      // Se for offer do streamer, enviar para todos os viewers
      if (role === 'streamer' && message.type === 'offer') {
        const viewerRoom = `${streamId}_viewer`;
        if (rooms.has(viewerRoom)) {
          rooms.get(viewerRoom).forEach(viewer => {
            viewer.send(JSON.stringify({
              type: 'offer',
              offer: message.offer,
              streamId: streamId
            }));
          });
        }
      }
      // Se for answer de um viewer, enviar apenas para o streamer
      else if (role === 'viewer' && message.type === 'answer') {
        const streamerRoom = `${streamId}_streamer`;
        if (rooms.has(streamerRoom)) {
          rooms.get(streamerRoom).forEach(streamer => {
            streamer.send(JSON.stringify({
              type: 'answer',
              answer: message.answer,
              viewerId: socket.id
            }));
          });
        }
      }
      // ICE candidates
      else if (message.type === 'ice-candidate') {
        if (role === 'streamer') {
          // Streamer envia para todos os viewers
          const viewerRoom = `${streamId}_viewer`;
          if (rooms.has(viewerRoom)) {
            rooms.get(viewerRoom).forEach(viewer => {
              viewer.send(JSON.stringify({
                type: 'ice-candidate',
                candidate: message.candidate,
                streamId: streamId
              }));
            });
          }
        } else {
          // Viewer envia apenas para o streamer
          const streamerRoom = `${streamId}_streamer`;
          if (rooms.has(streamerRoom)) {
            rooms.get(streamerRoom).forEach(streamer => {
              streamer.send(JSON.stringify({
                type: 'ice-candidate',
                candidate: message.candidate,
                viewerId: socket.id
              }));
            });
          }
        }
      }
      // Retransmitir outras mensagens para todos na sala (exceto o remetente)
      else {
        if (rooms.has(room)) {
          rooms.get(room).forEach(peer => {
            if (peer !== socket) {
              peer.send(data);
            }
          });
        }
      }
    } catch (e) {
      // Se não for JSON, retransmitir como está
      if (rooms.has(room)) {
        rooms.get(room).forEach(peer => {
          if (peer !== socket) {
            peer.send(data);
          }
        });
      }
    }
  });

  socket.on('close', () => {
    const leaveFrom = rooms.get(room);
    if (leaveFrom) {
      leaveFrom.delete(socket);
      if (!leaveFrom.size) {
        rooms.delete(room);
      }
    }

    // Se era streamer, remover do registro
    if (role === 'streamer') {
      streamers.delete(streamId);
      console.log(`[STREAMER] WebSocket ${socket.id} disconnected from stream: ${streamId}`);
    } else {
      console.log(`[VIEWER] WebSocket ${socket.id} disconnected from stream: ${streamId}`);
    }
  });

  socket.on('error', (error) => {
    console.error(`WebSocket ${socket.id} error:`, error);
  });
});

