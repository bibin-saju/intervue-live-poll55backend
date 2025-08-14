
import express from 'express';
import http from 'http';
import cors from 'cors';
import { Server } from 'socket.io';

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

// ----- In-memory state -----
let students = new Map(); // socketId -> { name }
let teacherSockets = new Set(); // socket ids of teachers
let currentPoll = null; // { id, question, options, durationSec, startedAt, deadline, answers: Map(studentSocketId->index), eligible: Set(socketId), timer }
let pastPolls = []; // array of { id, question, options, results: [counts], startedAt, endedAt }

const canCreateNewPoll = () => {
  if (!currentPoll) return true;
  const totalEligible = currentPoll.eligible.size;
  const answered = currentPoll.answers.size;
  return answered >= totalEligible;
};

const computeResults = (poll) => {
  const counts = Array(poll.options.length).fill(0);
  for (const idx of poll.answers.values()) {
    if (Number.isInteger(idx) && idx >= 0 && idx < counts.length) counts[idx]++;
  }
  return counts;
};

const endPoll = (reason = 'timeout') => {
  if (!currentPoll) return;
  const poll = currentPoll;
  if (poll.timer) {
    clearTimeout(poll.timer);
    poll.timer = null;
  }
  const results = computeResults(poll);
  const endedAt = Date.now();

  pastPolls.push({
    id: poll.id,
    question: poll.question,
    options: poll.options,
    results,
    startedAt: poll.startedAt,
    endedAt
  });

  io.emit('poll_results', {
    id: poll.id,
    question: poll.question,
    options: poll.options,
    results,
    startedAt: poll.startedAt,
    endedAt,
    reason
  });

  currentPoll = null;
};

io.on('connection', (socket) => {
  socket.on('register', ({ role, name }) => {
    if (role === 'teacher') {
      teacherSockets.add(socket.id);
      socket.emit('registered', { role });
    } else {
      const safeName = String(name || '').trim() || `Student-${socket.id.slice(0,5)}`;
      students.set(socket.id, { name: safeName });
      socket.emit('registered', { role: 'student', name: safeName });
      io.to([...teacherSockets]).emit('roster', { students: [...students.values()] });
    }

    if (currentPoll) {
      socket.emit('poll_started', {
        id: currentPoll.id,
        question: currentPoll.question,
        options: currentPoll.options,
        deadline: currentPoll.deadline,
        durationSec: currentPoll.durationSec,
        totalEligible: currentPoll.eligible.size,
        answered: currentPoll.answers.size
      });
    }
  });

  socket.on('create_poll', ({ question, options, durationSec = 60 }, cb) => {
    if (!teacherSockets.has(socket.id)) {
      cb && cb({ ok: false, error: 'Only teacher can create polls.' });
      return;
    }
    if (!canCreateNewPoll()) {
      cb && cb({ ok: false, error: 'Wait until all students answer the current poll.' });
      return;
    }
    const cleanOptions = (options || []).map(o => String(o).trim()).filter(Boolean);
    if (!question || cleanOptions.length < 2) {
      cb && cb({ ok: false, error: 'Provide a question and at least two options.' });
      return;
    }
    const id = `poll_${Date.now()}`;
    const startedAt = Date.now();
    const deadline = startedAt + (durationSec * 1000);
    const eligible = new Set(students.keys()); // snapshot of students at start
    currentPoll = {
      id, question, options: cleanOptions, durationSec, startedAt, deadline,
      answers: new Map(),
      eligible,
      timer: setTimeout(() => endPoll('timeout'), durationSec * 1000)
    };

    io.emit('poll_started', {
      id, question, options: cleanOptions, deadline, durationSec,
      totalEligible: eligible.size, answered: 0
    });

    cb && cb({ ok: true, pollId: id });
  });

  socket.on('submit_answer', ({ pollId, optionIndex }, cb) => {
    if (!currentPoll || currentPoll.id !== pollId) {
      cb && cb({ ok: false, error: 'No active poll or wrong poll id.' });
      return;
    }
    if (!currentPoll.eligible.has(socket.id)) {
      cb && cb({ ok: false, error: 'You are not eligible for this poll (joined late).' });
      return;
    }
    if (currentPoll.answers.has(socket.id)) {
      cb && cb({ ok: false, error: 'You have already answered.' });
      return;
    }
    const idx = Number(optionIndex);
    if (!Number.isInteger(idx) || idx < 0 || idx >= currentPoll.options.length) {
      cb && cb({ ok: false, error: 'Invalid option index.' });
      return;
    }
    currentPoll.answers.set(socket.id, idx);

    const answered = currentPoll.answers.size;
    io.emit('answer_count', { pollId: currentPoll.id, answered, totalEligible: currentPoll.eligible.size });

    cb && cb({ ok: true });

    if (answered >= currentPoll.eligible.size) {
      endPoll('all_answered');
    }
  });

  socket.on('end_poll', () => {
    if (!teacherSockets.has(socket.id)) return;
    if (currentPoll) endPoll('manual');
  });

  socket.on('remove_student', ({ name }, cb) => {
    if (!teacherSockets.has(socket.id)) {
      cb && cb({ ok: false, error: 'Only teacher can remove students.' });
      return;
    }
    let removed = false;
    for (const [sid, info] of students.entries()) {
      if (info.name === name) {
        students.delete(sid);
        io.to(sid).emit('removed');
        io.sockets.sockets.get(sid)?.disconnect(true);
        removed = true;
      }
    }
    io.to([...teacherSockets]).emit('roster', { students: [...students.values()] });
    cb && cb({ ok: removed });
  });

  socket.on('chat_message', ({ from, message }) => {
    const payload = { id: `msg_${Date.now()}`, from, message, at: Date.now() };
    io.emit('chat_message', payload);
  });

  socket.on('disconnect', () => {
    teacherSockets.delete(socket.id);
    if (students.has(socket.id)) {
      students.delete(socket.id);
      io.to([...teacherSockets]).emit('roster', { students: [...students.values()] });
    }
    if (currentPoll && currentPoll.eligible.has(socket.id)) {
      currentPoll.eligible.delete(socket.id);
      if (currentPoll.answers.size >= currentPoll.eligible.size) {
        endPoll('all_answered_or_left');
      }
    }
  });
});

app.get('/health', (req, res) => res.json({ ok: true }));
app.get('/past-polls', (req, res) => {
  res.json({ pastPolls });
});

const PORT = process.env.PORT || 4000;
server.listen(PORT, () => {
  console.log(`Server listening on http://localhost:${PORT}`);
});
