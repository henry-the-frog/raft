// raft.js — Raft consensus simulation

const STATES = { FOLLOWER: 'follower', CANDIDATE: 'candidate', LEADER: 'leader' };

export class LogEntry {
  constructor(term, command) { this.term = term; this.command = command; }
}

export class RaftNode {
  constructor(id, peers = []) {
    this.id = id;
    this.peers = peers;
    this.state = STATES.FOLLOWER;
    this.currentTerm = 0;
    this.votedFor = null;
    this.log = [];
    this.commitIndex = -1;
    this.lastApplied = -1;
    this.applied = []; // Applied commands

    // Leader state
    this.nextIndex = {};  // per peer
    this.matchIndex = {}; // per peer
    this.votesReceived = new Set();

    this._outbox = []; // Messages to send
  }

  // Start an election
  startElection() {
    this.currentTerm++;
    this.state = STATES.CANDIDATE;
    this.votedFor = this.id;
    this.votesReceived = new Set([this.id]);

    for (const peer of this.peers) {
      this._outbox.push({
        type: 'RequestVote',
        to: peer,
        term: this.currentTerm,
        candidateId: this.id,
        lastLogIndex: this.log.length - 1,
        lastLogTerm: this.log.length > 0 ? this.log[this.log.length - 1].term : 0,
      });
    }

    // Win immediately if single node
    if (this.peers.length === 0) this._becomeLeader();
  }

  // Handle incoming messages
  receive(msg) {
    if (msg.term > this.currentTerm) {
      this.currentTerm = msg.term;
      this.state = STATES.FOLLOWER;
      this.votedFor = null;
    }

    switch (msg.type) {
      case 'RequestVote': return this._handleRequestVote(msg);
      case 'RequestVoteReply': return this._handleRequestVoteReply(msg);
      case 'AppendEntries': return this._handleAppendEntries(msg);
      case 'AppendEntriesReply': return this._handleAppendEntriesReply(msg);
    }
  }

  _handleRequestVote(msg) {
    let voteGranted = false;
    if (msg.term >= this.currentTerm && (this.votedFor === null || this.votedFor === msg.candidateId)) {
      const lastTerm = this.log.length > 0 ? this.log[this.log.length - 1].term : 0;
      if (msg.lastLogTerm > lastTerm || (msg.lastLogTerm === lastTerm && msg.lastLogIndex >= this.log.length - 1)) {
        voteGranted = true;
        this.votedFor = msg.candidateId;
      }
    }
    this._outbox.push({ type: 'RequestVoteReply', to: msg.candidateId, term: this.currentTerm, voteGranted, from: this.id });
  }

  _handleRequestVoteReply(msg) {
    if (this.state !== STATES.CANDIDATE || msg.term !== this.currentTerm) return;
    if (msg.voteGranted) {
      this.votesReceived.add(msg.from);
      const majority = Math.floor((this.peers.length + 1) / 2) + 1;
      if (this.votesReceived.size >= majority) this._becomeLeader();
    }
  }

  _becomeLeader() {
    this.state = STATES.LEADER;
    for (const peer of this.peers) {
      this.nextIndex[peer] = this.log.length;
      this.matchIndex[peer] = -1;
    }
  }

  // Leader appends command
  appendCommand(command) {
    if (this.state !== STATES.LEADER) throw new Error('Not leader');
    this.log.push(new LogEntry(this.currentTerm, command));

    // Send AppendEntries to all peers
    for (const peer of this.peers) {
      const prevIndex = this.nextIndex[peer] - 1;
      this._outbox.push({
        type: 'AppendEntries',
        to: peer, from: this.id, term: this.currentTerm,
        prevLogIndex: prevIndex,
        prevLogTerm: prevIndex >= 0 ? this.log[prevIndex].term : 0,
        entries: this.log.slice(this.nextIndex[peer]),
        leaderCommit: this.commitIndex,
      });
    }
  }

  _handleAppendEntries(msg) {
    if (msg.term < this.currentTerm) {
      this._outbox.push({ type: 'AppendEntriesReply', to: msg.from, term: this.currentTerm, success: false, from: this.id });
      return;
    }
    this.state = STATES.FOLLOWER;

    // Append entries
    for (let i = 0; i < msg.entries.length; i++) {
      const idx = msg.prevLogIndex + 1 + i;
      this.log[idx] = msg.entries[i];
    }
    if (this.log.length > msg.prevLogIndex + 1 + msg.entries.length) {
      this.log.length = msg.prevLogIndex + 1 + msg.entries.length;
    }

    if (msg.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(msg.leaderCommit, this.log.length - 1);
      this._applyCommitted();
    }

    this._outbox.push({
      type: 'AppendEntriesReply', to: msg.from, term: this.currentTerm,
      success: true, from: this.id, matchIndex: this.log.length - 1,
    });
  }

  _handleAppendEntriesReply(msg) {
    if (this.state !== STATES.LEADER) return;
    if (msg.success) {
      this.matchIndex[msg.from] = msg.matchIndex;
      this.nextIndex[msg.from] = msg.matchIndex + 1;
      this._updateCommitIndex();
    }
  }

  _updateCommitIndex() {
    for (let n = this.log.length - 1; n > this.commitIndex; n--) {
      const matches = [this.id, ...this.peers.filter(p => this.matchIndex[p] >= n)];
      const majority = Math.floor((this.peers.length + 1) / 2) + 1;
      if (matches.length >= majority && this.log[n].term === this.currentTerm) {
        this.commitIndex = n;
        this._applyCommitted();
        break;
      }
    }
  }

  _applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied++;
      this.applied.push(this.log[this.lastApplied].command);
    }
  }

  flush() { const msgs = this._outbox; this._outbox = []; return msgs; }
}

export { STATES };
