"""Your protocol.

    make run SCENARIO=leo              # in ns-3, the simulated network

What the base class gives you, on both Sender and Receiver:

    self.send_datagram(data, to=None)   put bytes on the wire, at most 1472 of
                                        them. `to` is a peer name or an address;
                                        it can be left out when there is only
                                        one peer
    self.set_timer(name, delay_s)       call on_timer(name) after delay_s.
                                        setting it again replaces it
    self.cancel_timer(name)
    self.timer_pending(name)
    self.now()                          seconds since the trial started
    self.peers                          peer name -> address
    self.log(*parts)                    a line in runs/<run>/<host>.log
    self.stop()                         leave the event loop

Receiver only:

    self.deliver(msg_id, payload)       hand a complete message to the
                                        application. only correct bytes count
    self.delivered(msg_id)              True if that message already counted

Set SCENARIO below to the scenario you chose; the Gradescope autograder
refuses a protocol.py without it.

Every byte you send is counted, headers included, so overhead can be measured
example/baseline_stopwait/protocol.py shows a simple example protocol
transportlab/api.py has relevant functions.
"""

from __future__ import annotations
import struct
import heapq
from collections import deque
from dataclasses import dataclass, field

from transportlab.api import Receiver, Sender, MAX_DATAGRAM

# The scenario your team chose: "leo", "datacenter" or "sensor". Gradescope
# grades your protocol on this scenario, and rejects it while this is empty.
SCENARIO = "leo"
DATA, ACK = 0, 1
DATA_HEADER = struct.Struct("!BIIHH")
ACK_HEADER = struct.Struct("!BI")
FRAGMENT_SIZE = MAX_DATAGRAM - DATA_HEADER.size
WINDOW = 512
MAX_CWND = 128
RTO_S = 0.15
ACK_EVERY = 4
ACK_DELAY_S = 0.005
FAST_RETX_THRESHOLD = 2
MIN_RTO_S = 0.075
MAX_RTO_S = 0.6
ALPHA = 1 / 8
BETA = 1 / 4
INITIAL_CWND = 16
MIN_CWND = 8
DECREASE_FACTOR = 0.7
RTT_GROWTH_THRESHOLD = 0.002
CONGESTION_ROUNDS = 3

@dataclass
class SendState:
    next_seq: int = 0
    base: int = 0
    sent_until: int = 0
    backlog: list = field(default_factory=list)
    enqueue_order: int = 0
    outstanding: dict = field(default_factory = dict)
    gap_evidence: dict = field(default_factory = dict)
    fast_retransmitted: set = field(default_factory = set)
    sent_at: dict = field(default_factory = dict)
    retransmitted: set = field(default_factory = set)
    srtt:float | None = None
    rttvar: float = 0.0
    rto: float = RTO_S
    cwnd: float = INITIAL_CWND
    ssthresh:float = MAX_CWND
    min_rtt: float = float("inf")
    previous_rtt:float | None = None
    rtt_growth_rounds: int = 0
    cc_next_check: float = 0.0

@dataclass
class ReceiveState:
    next_expected: int = 0
    received_ahead: set = field(default_factory = set)
    fragments: dict = field(default_factory = dict)
    pending_acks: int = 0


class MySender(Sender):
    def on_start(self):
        """Once, before any messages arrive. Set up your state here."""
        self.flows = {}
    def on_app_data(self, msg):
        """The application has a message for you. You'll need this.

        msg.msg_id, msg.payload (bytes), msg.dst (the receiver's name),
        msg.size, and msg.deadline_s (None when there is no deadline).
        """
        state = self.flows.setdefault(msg.dst, SendState())
        payload = msg.payload
        count = max(1, (len(payload) + FRAGMENT_SIZE - 1) // FRAGMENT_SIZE)
        for index in range(count):
            fragment = payload[index * FRAGMENT_SIZE:(index + 1) * FRAGMENT_SIZE]
            # Absolute application deadline; untimed data remains reliable.
            deadline = float("inf") if msg.deadline_s is None else msg.offered_s + msg.deadline_s
            heapq.heappush(state.backlog, (deadline, state.enqueue_order, msg.msg_id, index, count, fragment))
            state.enqueue_order += 1
        self._fill_window(msg.dst)
    def _timer_name(self, dst, seq):
        return f"rto:{dst}:{seq}"

    def _update_rtt(self, state, sample_rtt):
        if sample_rtt <= 0:
            return
        if state.srtt is None:
            state.srtt = sample_rtt
            state.rttvar = sample_rtt / 2
        else:
            state.rttvar = ((1 - BETA) * state.rttvar + BETA * abs(state.srtt - sample_rtt))
            state.srtt = ((1 - ALPHA) * state.srtt + ALPHA * sample_rtt)
        state.rto = max(MIN_RTO_S, min(MAX_RTO_S, state.srtt + 4 * state.rttvar))

    def _update_congestion(self, state, newly_acked, rtt_sample):
        if rtt_sample is not None:
            state.min_rtt = min(state.min_rtt, rtt_sample)
            if self.now() >= state.cc_next_check:
                if state.previous_rtt is not None:
                    rising = (state.srtt > state.previous_rtt + RTT_GROWTH_THRESHOLD)
                    elevated = (state.srtt > 1.15 * state.min_rtt)
                    if rising and elevated:
                        state.rtt_growth_rounds += 1
                    else:
                        state.rtt_growth_rounds = 0
                state.previous_rtt = state.srtt
                state.cc_next_check = (self.now() + state.srtt)
        if state.rtt_growth_rounds >= CONGESTION_ROUNDS:
            state.ssthresh = max(MIN_CWND, state.cwnd * DECREASE_FACTOR)
            state.cwnd = state.ssthresh
            state.rtt_growth_rounds = 0
            return
        if state.rtt_growth_rounds > 0:
            return
        for _ in newly_acked:
            if state.cwnd < state.ssthresh:
                state.cwnd += 1
            else:
                state.cwnd += 1 / state.cwnd
        state.cwnd = min(MAX_CWND, state.cwnd)

    def _transmit(self, dst, seq):
        state = self.flows[dst]
        if seq in state.sent_at:
            state.retransmitted.add(seq)
        state.sent_at[seq] = self.now()
        self.send_datagram(self.flows[dst].outstanding[seq], to = dst)
        self.set_timer(self._timer_name(dst, seq), state.rto)

    def _fill_window(self, dst):
        state = self.flows[dst]
        while state.backlog and state.next_seq < state.base + WINDOW and len(state.outstanding) < int(state.cwnd):
            _, _, msg_id, index, count, fragment = heapq.heappop(state.backlog)
            seq = state.next_seq
            state.next_seq += 1
            packet = DATA_HEADER.pack(DATA, seq, msg_id, index, count) + fragment
            state.outstanding[seq] = packet
            state.sent_until = seq + 1
            self._transmit(dst, seq)

    def on_datagram(self, data, addr):
        """A datagram arrived from the network, such as an ack."""
        if len(data) < ACK_HEADER.size or len(data) > ACK_HEADER.size + WINDOW // 8:
            return
        kind, cumulative = ACK_HEADER.unpack_from(data)
        if kind != ACK:
            return
        dst = next((name for name in self.flows if self.peer(name) == addr), None)
        if dst is None: 
            return
        state = self.flows[dst]
        if cumulative < state.base or cumulative > state.sent_until:
            return
        
        bitmap = int.from_bytes(data[ACK_HEADER.size:], "little")
        newly_acked = []
        rtt_sample = None
        for seq in list (state.outstanding):
            if seq < cumulative or (seq >= cumulative and (bitmap >> (seq - cumulative)) & 1):
                newly_acked.append(seq)
                if (seq not in state.retransmitted and seq in state.sent_at):
                    rtt_sample = (self.now() - state.sent_at[seq])
                state.sent_at.pop(seq, None)
                state.retransmitted.discard(seq)
                del state.outstanding[seq]
                self.cancel_timer(self._timer_name(dst, seq))
                state.gap_evidence.pop(seq, None)
                state.fast_retransmitted.discard(seq)
        if rtt_sample is not None:
            self._update_rtt(state, rtt_sample)
        self._update_congestion(state, newly_acked, rtt_sample)
        state.base = cumulative
        for seq in list(state.outstanding):
            later_acks = sum(1 for acked_seq in newly_acked if acked_seq > seq)
            if later_acks == 0:
                continue
            state.gap_evidence[seq] = (state.gap_evidence.get(seq, 0) + later_acks)
            if (state.gap_evidence[seq] >= FAST_RETX_THRESHOLD and seq not in state.fast_retransmitted):
                state.fast_retransmitted.add(seq)
                self._transmit(dst, seq)
        self._fill_window(dst)

    def on_timer(self, name):
        """A timer you set with self.set_timer(name, ...) went off."""
        if name.startswith("rto:"):
            _, dst, seq = name.split(":", 2)
            seq = int(seq)
            if seq in self.flows[dst].outstanding:
                self._transmit(dst, seq)
    def on_stop(self):
        """Once, at the end of the trial."""


class MyReceiver(Receiver):
    def on_start(self):
        """Once, at the start of the trial."""
        self.flows = {}
        self.ack_timers  = {}

    def _ack_timer(self, addr):
        return f"ack:{addr[0]}:{addr[1]}"
    
    def _send_ack(self, addr):
        state = self.flows[addr]
        bitmap = 0
        for seq in state.received_ahead:
            bitmap |= 1 << (seq - state.next_expected)
        bitmap_bytes = bitmap.to_bytes((bitmap.bit_length() + 7)//8, "little")
        self.send_datagram(ACK_HEADER.pack(ACK, state.next_expected) + bitmap_bytes, to=addr)
        state.pending_acks = 0
        name = self._ack_timer(addr)
        self.cancel_timer(name)
        self.ack_timers.pop(name, None)

    def on_datagram(self, data, addr):
        """A datagram arrived from the network. You'll need this.

        Call self.deliver(msg_id, payload) when you have a whole message.
        `addr` is where it came from, if you want to reply.
        """
        if len(data) < DATA_HEADER.size:
            return
        kind, seq, msg_id, index, count = DATA_HEADER.unpack_from(data)
        if kind != DATA or not count or index >= count:
            return
        state = self.flows.setdefault(addr, ReceiveState())
        if seq < state.next_expected or seq in state.received_ahead:
            self._send_ack(addr)
            return
        if seq >= state.next_expected + WINDOW:
            self._send_ack(addr)
            return
        gap = seq != state.next_expected
        state.received_ahead.add(seq)
        while state.next_expected in state.received_ahead:
            state.received_ahead.remove(state.next_expected)
            state.next_expected += 1
        if not self.delivered(msg_id):
            parts = state.fragments.setdefault(msg_id, {})
            parts[index] = data[DATA_HEADER.size:]
            if len(parts) == count:
                self.deliver(msg_id, b"".join(parts[i] for i in range(count)))
                del state.fragments[msg_id]
        state.pending_acks += 1
        if gap or state.pending_acks >= ACK_EVERY:
            self._send_ack(addr)
        else:
            name = self._ack_timer(addr)
            if not self.timer_pending(name):
                self.ack_timers[name] = addr
                self.set_timer(name, ACK_DELAY_S)

    def on_timer(self, name):
        """A timer you set with self.set_timer(name, ...) went off."""
        addr = self.ack_timers.get(name)
        if addr is not None:
            self._send_ack(addr)

    def on_stop(self):
        """Once, at the end of the trial."""


SENDER, RECEIVER = MySender, MyReceiver
