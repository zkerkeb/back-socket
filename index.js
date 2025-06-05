/**
 * 🚀 SERVEUR WEBSOCKET ÉDUCATIF AVEC SOCKET.IO
 * 
 * Ce serveur démontre les concepts clés des WebSockets :
 * - Connexion/déconnexion en temps réel
 * - Émission et réception d'événements
 * - Broadcasting (diffusion à tous les clients)
 * - Rooms (salles privées)
 * - Gestion d'état partagé
 */

import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import cors from 'cors';

// Configuration du serveur Express
const app = express();
const server = createServer(app);

// Configuration de Socket.IO avec CORS pour permettre les connexions du frontend
const io = new Server(server, {
  cors: {
    origin: "*", // URL du frontend Vite
    methods: ["GET", "POST"]
  }
});

// Middleware
app.use(cors());
app.use(express.json());

// 📊 ÉTAT GLOBAL PARTAGÉ - Données synchronisées entre tous les clients
let globalState = {
  // Compteur global que tous les utilisateurs peuvent modifier
  counter: 0,
  
  // Liste des utilisateurs connectés
  connectedUsers: [],
  
  // Sondage en cours
  currentPoll: {
    question: "Quel est votre langage de programmation préféré ?",
    options: ["JavaScript", "Python", "Java", "C++"],
    votes: [0, 0, 0, 0], // Nombre de votes pour chaque option
    isActive: true
  },
  
  // Historique des messages du chat
  chatMessages: []
};

// 🎯 FONCTIONS UTILITAIRES

/**
 * Génère un ID unique pour les utilisateurs
 */
function generateUserId() {
  return Math.random().toString(36).substr(2, 9);
}

/**
 * Trouve un utilisateur par son socket ID
 */
function findUserBySocketId(socketId) {
  return globalState.connectedUsers.find(user => user.socketId === socketId);
}

/**
 * Supprime un utilisateur de la liste des connectés
 */
function removeUser(socketId) {
  globalState.connectedUsers = globalState.connectedUsers.filter(
    user => user.socketId !== socketId
  );
}

// 🔌 GESTION DES CONNEXIONS WEBSOCKET
io.on('connection', (socket) => {
  console.log(`🔗 Nouvel utilisateur connecté: ${socket.id}`);
  
  // ==========================================
  // 📥 ÉVÉNEMENT : CONNEXION D'UN UTILISATEUR
  // ==========================================
  socket.on('user:join', (userData) => {
    console.log(`👤 Utilisateur rejoint: ${userData.username}`);
    
    // Créer l'objet utilisateur
    const newUser = {
      id: generateUserId(),
      username: userData.username,
      socketId: socket.id,
      joinedAt: new Date().toISOString()
    };
    
    // Ajouter à la liste des utilisateurs connectés
    globalState.connectedUsers.push(newUser);
    
    // 📡 ENVOI : Envoyer l'état initial au nouveau client
    socket.emit('state:initial', {
      user: newUser,
      globalState: globalState
    });
    
    // 📢 BROADCAST : Notifier tous les autres clients qu'un utilisateur a rejoint
    socket.broadcast.emit('user:joined', {
      user: newUser,
      connectedUsers: globalState.connectedUsers
    });
    
    // Message de bienvenue dans le chat
    const welcomeMessage = {
      id: Date.now(),
      username: 'Système',
      message: `${userData.username} a rejoint la conversation !`,
      timestamp: new Date().toISOString(),
      isSystem: true
    };
    
    globalState.chatMessages.push(welcomeMessage);
    io.emit('chat:message', welcomeMessage);
  });
  
  // ==========================================
  // 💬 GESTION DU CHAT EN TEMPS RÉEL
  // ==========================================
  socket.on('chat:send', (messageData) => {
    const user = findUserBySocketId(socket.id);
    
    if (!user) {
      socket.emit('error', { message: 'Utilisateur non trouvé' });
      return;
    }
    
    // Créer le message
    const newMessage = {
      id: Date.now(),
      username: user.username,
      message: messageData.message,
      timestamp: new Date().toISOString(),
      isSystem: false
    };
    
    // Ajouter au chat global
    globalState.chatMessages.push(newMessage);
    
    // Limiter l'historique à 50 messages
    if (globalState.chatMessages.length > 50) {
      globalState.chatMessages = globalState.chatMessages.slice(-50);
    }
    
    console.log(`💬 Message de ${user.username}: ${messageData.message}`);
    
    // 📢 BROADCAST : Envoyer le message à TOUS les clients connectés
    io.emit('chat:message', newMessage);
  });
  
  // ==========================================
  // 🔢 COMPTEUR GLOBAL SYNCHRONISÉ
  // ==========================================
  socket.on('counter:increment', () => {
    const user = findUserBySocketId(socket.id);
    
    if (user) {
      globalState.counter++;
      console.log(`➕ ${user.username} a incrémenté le compteur: ${globalState.counter}`);
      
      // 📢 BROADCAST : Synchroniser le compteur avec tous les clients
      io.emit('counter:updated', {
        counter: globalState.counter,
        updatedBy: user.username
      });
    }
  });
  
  socket.on('counter:decrement', () => {
    const user = findUserBySocketId(socket.id);
    
    if (user) {
      globalState.counter--;
      console.log(`➖ ${user.username} a décrémenté le compteur: ${globalState.counter}`);
      
      // 📢 BROADCAST : Synchroniser le compteur avec tous les clients
      io.emit('counter:updated', {
        counter: globalState.counter,
        updatedBy: user.username
      });
    }
  });
  
  socket.on('counter:reset', () => {
    const user = findUserBySocketId(socket.id);
    
    if (user) {
      globalState.counter = 0;
      console.log(`🔄 ${user.username} a remis le compteur à zéro`);
      
      // 📢 BROADCAST : Synchroniser le compteur avec tous les clients
      io.emit('counter:updated', {
        counter: globalState.counter,
        updatedBy: user.username
      });
    }
  });
  
  // ==========================================
  // 🗳️ SYSTÈME DE SONDAGE EN TEMPS RÉEL
  // ==========================================
  socket.on('poll:vote', (data) => {
    const user = findUserBySocketId(socket.id);
    
    if (!user) {
      socket.emit('error', { message: 'Utilisateur non trouvé' });
      return;
    }
    
    if (!globalState.currentPoll.isActive) {
      socket.emit('error', { message: 'Aucun sondage actif' });
      return;
    }
    
    const { optionIndex } = data;
    
    // Vérifier que l'index est valide
    if (optionIndex < 0 || optionIndex >= globalState.currentPoll.options.length) {
      socket.emit('error', { message: 'Option invalide' });
      return;
    }
    
    // Incrémenter le vote
    globalState.currentPoll.votes[optionIndex]++;
    
    console.log(`🗳️ ${user.username} a voté pour: ${globalState.currentPoll.options[optionIndex]}`);
    
    // 📢 BROADCAST : Mettre à jour les résultats pour tous
    io.emit('poll:updated', {
      poll: globalState.currentPoll,
      voter: user.username
    });
  });
  
  socket.on('poll:create', (pollData) => {
    const user = findUserBySocketId(socket.id);
    
    if (user) {
      globalState.currentPoll = {
        question: pollData.question,
        options: pollData.options,
        votes: new Array(pollData.options.length).fill(0),
        isActive: true,
        createdBy: user.username
      };
      
      console.log(`📊 Nouveau sondage créé par ${user.username}: ${pollData.question}`);
      
      // 📢 BROADCAST : Nouveau sondage pour tous
      io.emit('poll:new', globalState.currentPoll);
    }
  });
  
  // ==========================================
  // 🔌 ÉVÉNEMENT : DÉCONNEXION
  // ==========================================
  socket.on('disconnect', () => {
    const user = findUserBySocketId(socket.id);
    
    if (user) {
      console.log(`👋 Utilisateur déconnecté: ${user.username}`);
      
      // Supprimer de la liste des connectés
      removeUser(socket.id);
      
      // Message de départ dans le chat
      const leaveMessage = {
        id: Date.now(),
        username: 'Système',
        message: `${user.username} a quitté la conversation.`,
        timestamp: new Date().toISOString(),
        isSystem: true
      };
      
      globalState.chatMessages.push(leaveMessage);
      
      // 📢 BROADCAST : Notifier les autres de la déconnexion
      socket.broadcast.emit('user:left', {
        user: user,
        connectedUsers: globalState.connectedUsers
      });
      
      socket.broadcast.emit('chat:message', leaveMessage);
    }
  });
  
  // ==========================================
  // 🎯 ÉVÉNEMENTS POUR L'APPRENTISSAGE
  // ==========================================
  
  // Événement pour tester la communication bidirectionnelle
  socket.on('ping', () => {
    console.log(`🏓 Ping reçu de ${socket.id}`);
    socket.emit('pong', { timestamp: Date.now() });
  });
  
  // Événement pour obtenir l'état actuel
  socket.on('state:request', () => {
    socket.emit('state:current', globalState);
  });
});

// 🌐 ROUTES HTTP (pour vérifier que le serveur fonctionne)
app.get('/', (req, res) => {
  res.json({
    message: '🚀 Serveur WebSocket éducatif en fonctionnement !',
    connectedUsers: globalState.connectedUsers.length,
    timestamp: new Date().toISOString()
  });
});

app.get('/stats', (req, res) => {
  res.json({
    connectedUsers: globalState.connectedUsers.length,
    totalMessages: globalState.chatMessages.length,
    counter: globalState.counter,
    currentPoll: globalState.currentPoll
  });
});

// 🎬 DÉMARRAGE DU SERVEUR
const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
  console.log(`
🎓 ═══════════════════════════════════════════════════════
   SERVEUR WEBSOCKET ÉDUCATIF DÉMARRÉ !
   
   🌐 URL: http://localhost:${PORT}
   📊 Stats: http://localhost:${PORT}/stats
   
   🔍 Concepts enseignés :
   ├── ✅ Connexion/Déconnexion en temps réel
   ├── ✅ Émission et réception d'événements
   ├── ✅ Broadcasting (diffusion)
   ├── ✅ Gestion d'état partagé
   ├── ✅ Chat en temps réel
   ├── ✅ Compteur synchronisé
   └── ✅ Sondages interactifs
   
═══════════════════════════════════════════════════════ 🎓
  `);
}); 