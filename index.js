// server.js
require('dotenv').config();
const express = require('express');
const mongoose = require('mongoose');
const http = require('http');
const socketIoLib = require('socket.io');
const aedes = require('aedes')();
const net = require('net');
const cors = require('cors');
const process = require('process');

// ---------- Config (from env, with defaults) ----------
const MONGO_URL = process.env.MONGO_URL || 'mongodb://127.0.0.1:27017/hotel_db';
const MQTT_PORT = parseInt(process.env.MQTT_PORT || '1883', 10);
const HTTP_PORT = parseInt(process.env.HTTP_PORT || '4000', 10);
const ALLOW_ORIGIN = process.env.ALLOW_ORIGIN || '*';

// ---------- Express + HTTP + Socket.IO ----------
const app = express();
app.use(express.json());
app.use(cors({ origin: ALLOW_ORIGIN }));

const httpServer = http.createServer(app);
const io = socketIoLib(httpServer, { cors: { origin: ALLOW_ORIGIN } });

// ---------- Mongoose Models ----------
mongoose.set('strictQuery', true);
mongoose
  .connect(MONGO_URL, { useNewUrlParser: true, useUnifiedTopology: true })
  .then(() => console.log('✅ Connected to MongoDB'))
  .catch(err => {
    console.error('❌ MongoDB connection error:', err);
    process.exit(1);
  });

const hotelSchema = new mongoose.Schema({
  id: String,
  name: String,
  location: String,
  address: String,
  phone: String,
  email: String,
  rating: Number,
  description: String,
  image: String,
  status: String,
  lastActivity: String,
  manager: {
    name: String,
    phone: String,
    email: String,
    status: String,
  },
}, { timestamps: true });

const roomSchema = new mongoose.Schema({
  hotelId: String,
  id: Number,
  number: String,
  status: String,
  hasMasterKey: Boolean,
  hasLowPower: Boolean,
  powerStatus: String,
  occupantType: String,
}, { timestamps: true });

const attendanceSchema = new mongoose.Schema({
  hotelId: String,
  card_uid: String,
  role: String,
  check_in: String,
  check_out: String,
  duration: Number,
  room: String,
}, { timestamps: true });

const alertSchema = new mongoose.Schema({
  hotelId: String,
  card_uid: String,
  role: String,
  alert_message: String,
  triggered_at: String,
  room: String,
}, { timestamps: true });

const deniedSchema = new mongoose.Schema({
  hotelId: String,
  card_uid: String,
  role: String,
  denial_reason: String,
  attempted_at: String,
  room: String,
}, { timestamps: true });

const userSchema = new mongoose.Schema({
  hotelId: String,
  id: String,
  name: String,
  email: String,
  role: String,
  status: String,
  lastLogin: String,
  avatar: String,
}, { timestamps: true });

const cardSchema = new mongoose.Schema({
  hotelId: String,
  id: String,
  roomNumber: String,
  guestName: String,
  status: String,
  expiryDate: String,
  lastUsed: String,
}, { timestamps: true });

const activitySchema = new mongoose.Schema({
  hotelId: String,
  id: String,
  type: String,
  action: String,
  user: String,
  time: String,
}, { timestamps: true });

const Hotel = mongoose.model('Hotel', hotelSchema);
const Room = mongoose.model('Room', roomSchema);
const Attendance = mongoose.model('Attendance', attendanceSchema);
const Alert = mongoose.model('Alert', alertSchema);
const Denied = mongoose.model('Denied', deniedSchema);
const User = mongoose.model('User', userSchema);
const Card = mongoose.model('Card', cardSchema);
const Activity = mongoose.model('Activity', activitySchema);

// ---------- Initialize Hotel Data (run once if not present) ----------
async function initializeHotels() {
  try {
    const hotels = [
      {
        id: "1",
        name: "Coastal Grand Hotel - Ooty",
        location: "Ooty, Tamil Nadu",
        address: "456 Hill Road, Ooty, Tamil Nadu",
        phone: "+91 90476 28844",
        email: "rajesh.kumar@coastalgrand.com",
        rating: 4.7,
        description: "Scenic hill station hotel with modern amenities and exceptional service.",
        image: "/placeholder.jpg",
        status: "active",
        lastActivity: "2 minutes ago",
        manager: {
          name: "Rajesh Kumar",
          phone: "+91 90476 28844",
          email: "rajesh.kumar@coastalgrand.com",
          status: "online",
        },
      },
      // add more default hotels here if needed
    ];

    for (const hotel of hotels) {
      await Hotel.findOneAndUpdate({ id: hotel.id }, hotel, { upsert: true });
    }
    console.log('✅ Hotels initialized (upserted defaults)');
  } catch (err) {
    console.error('Error initializing hotels:', err);
  }
}
mongoose.connection.once('open', initializeHotels);

// ---------- MQTT (Aedes) Server ----------
const mqttServer = net.createServer(aedes.handle);

mqttServer.listen(MQTT_PORT, () => {
  console.log(`🐝 MQTT broker listening on port ${MQTT_PORT}`);
});

// Robust publish handler
aedes.on('publish', async (packet, client) => {
  try {
    if (!packet || !packet.topic || !packet.payload) return;
    const topic = packet.topic.toString();
    // Only process topics that start with campus/room/
    if (!topic.startsWith('campus/room/')) return;

    const parts = topic.split('/');
    // expected: ['campus', 'room', building, floor, roomNum, type]
    if (parts.length < 6) {
      console.warn('MQTT topic format unexpected:', topic);
      return;
    }

    const building = parts[2];
    const floor = parts[3];
    const roomNum = parts[4];
    const type = parts.slice(5).join('/'); // in case type contains slashes
    let data = null;

    // try parse payload JSON safely
    try {
      data = JSON.parse(packet.payload.toString());
    } catch (err) {
      console.warn('Could not parse MQTT payload as JSON:', packet.payload.toString());
      return;
    }

    // attach derived fields
    data.room = roomNum;
    data.hotelId = floor; // mapping floor -> hotelId (as per your design)

    let newActivity = null;

    if (type === 'attendance') {
      await new Attendance(data).save();
      console.log(`Saved attendance for room ${roomNum} in hotel ${data.hotelId}`, data);

      // Determine room update fields
      let update = {};
      let hasMasterKeyUpdate = {};
      if (data.check_in) {
        const status = data.role === 'Maintenance' ? 'maintenance' : 'occupied';
        update = {
          status,
          occupantType: data.role ? data.role.toLowerCase() : null,
          powerStatus: 'on',
        };
        if (data.role === 'Manager') hasMasterKeyUpdate = { hasMasterKey: true };
      } else {
        update = {
          status: 'vacant',
          occupantType: null,
          powerStatus: 'off',
        };
        if (data.role === 'Manager') hasMasterKeyUpdate = { hasMasterKey: false };
      }

      const fullUpdate = { ...update, ...hasMasterKeyUpdate };
      const updatedRoom = await Room.findOneAndUpdate(
        { hotelId: data.hotelId, number: roomNum },
        fullUpdate,
        { upsert: true, new: true }
      );
      // notify clients
      io.emit(`roomUpdate:${data.hotelId}`, { roomNum, ...fullUpdate });

      // create activity
      const activityType = data.check_in ? 'checkin' : 'checkout';
      const action = `${data.role} checked ${data.check_in ? 'in' : 'out'} to Room ${data.room}`;
      const time = data.check_in || data.check_out;
      newActivity = {
        hotelId: data.hotelId,
        id: new Date().getTime().toString(),
        type: activityType,
        action,
        user: data.role,
        time,
      };
    } else if (type === 'alerts') {
      await new Alert(data).save();
      console.log(`Saved alert for room ${roomNum} in hotel ${data.hotelId}`, data);

      const action = `Alert: ${data.alert_message} for ${data.role} in Room ${data.room}`;
      const time = data.triggered_at;
      newActivity = {
        hotelId: data.hotelId,
        id: new Date().getTime().toString(),
        type: 'security',
        action,
        user: 'System',
        time,
      };
    } else if (type === 'denied_access') {
      await new Denied(data).save();
      console.log(`Saved denied access for room ${roomNum} in hotel ${data.hotelId}`, data);

      const action = `Denied access to ${data.role}: ${data.denial_reason} for Room ${data.room}`;
      const time = data.attempted_at;
      newActivity = {
        hotelId: data.hotelId,
        id: new Date().getTime().toString(),
        type: 'security',
        action,
        user: data.role,
        time,
      };
    } else {
      // other types: store raw payload as activity (optional)
      console.log('Unhandled MQTT type:', type);
    }

    if (newActivity) {
      const savedActivity = await new Activity(newActivity).save();
      io.emit(`activityUpdate:${data.hotelId}`, savedActivity);
    }
  } catch (err) {
    console.error('Error processing MQTT message:', err);
  }
});

// ---------- HTTP API Endpoints ----------
app.get('/api/hotel/:hotelId', async (req, res) => {
  try {
    const hotelId = req.params.hotelId;
    const hotel = await Hotel.findOne({ id: hotelId });
    if (!hotel) return res.status(404).json({ error: 'Hotel not found' });

    const rooms = await Room.find({ hotelId });
    const totalRooms = rooms.length;
    const activeRooms = rooms.filter((r) => r.status === 'occupied' || r.status === 'maintenance').length;
    const occupancy = totalRooms ? Math.round((activeRooms / totalRooms) * 100) : 0;
    res.json({ ...hotel.toObject(), totalRooms, activeRooms, occupancy });
  } catch (error) {
    console.error('Error fetching hotel:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.put('/api/hotel/:hotelId', async (req, res) => {
  try {
    const hotelId = req.params.hotelId;
    await Hotel.findOneAndUpdate({ id: hotelId }, req.body, { upsert: true });
    res.json({ message: 'Hotel updated successfully' });
  } catch (error) {
    console.error('Error updating hotel:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/hotels', async (req, res) => {
  try {
    const hotels = await Hotel.find();
    const hotelsWithStats = await Promise.all(hotels.map(async (hotel) => {
      const rooms = await Room.find({ hotelId: hotel.id });
      const totalRooms = rooms.length;
      const activeRooms = rooms.filter((r) => r.status === 'occupied' || r.status === 'maintenance').length;
      const occupancy = totalRooms ? Math.round((activeRooms / totalRooms) * 100) : 0;
      return { ...hotel.toObject(), totalRooms, activeRooms, occupancy };
    }));
    res.json(hotelsWithStats);
  } catch (error) {
    console.error('Error fetching hotels:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/rooms/:hotelId', async (req, res) => {
  try {
    const rooms = await Room.find({ hotelId: req.params.hotelId }).sort({ number: 1 });
    res.json(rooms);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/attendance/:hotelId', async (req, res) => {
  try {
    const data = await Attendance.find({ hotelId: req.params.hotelId }).sort({ createdAt: -1 });
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/alerts/:hotelId', async (req, res) => {
  try {
    const data = await Alert.find({ hotelId: req.params.hotelId }).sort({ createdAt: -1 });
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/denied_access/:hotelId', async (req, res) => {
  try {
    const data = await Denied.find({ hotelId: req.params.hotelId }).sort({ createdAt: -1 });
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/users/:hotelId', async (req, res) => {
  try {
    const data = await User.find({ hotelId: req.params.hotelId });
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/cards/:hotelId', async (req, res) => {
  try {
    const data = await Card.find({ hotelId: req.params.hotelId });
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/activity/:hotelId', async (req, res) => {
  try {
    const data = await Activity.find({ hotelId: req.params.hotelId }).sort({ createdAt: -1 });
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// ---------- Socket.IO (simple connection logging) ----------
io.on('connection', (socket) => {
  console.log('⚡ Client connected via socket.io:', socket.id);
  socket.on('disconnect', () => {
    console.log('❌ Socket disconnected:', socket.id);
  });
});

// ---------- Start HTTP Server ----------
httpServer.listen(HTTP_PORT, () => {
  console.log(`🌍 HTTP & Socket.IO server listening on port ${HTTP_PORT}`);
});

// ---------- Graceful error handling ----------
process.on('uncaughtException', (err) => {
  console.error('Uncaught Exception:', err);
});
process.on('unhandledRejection', (reason) => {
  console.error('Unhandled Rejection:', reason);
});
