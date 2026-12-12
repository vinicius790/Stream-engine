//! Coordenador de Checkpoints Não Alinhados (Chandy-Lamport Unaligned Checkpoints)
//! capturando estado do operador + registros in-flight em canais de entrada/saída.

use std::collections::{BTreeMap, VecDeque};
use serde::{Deserialize, Serialize};
use crate::error::{Result, StreamError};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct InFlightRecord<T> {
    pub channel_id: usize,
    pub sequence: u64,
    pub payload: T,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnalignedCheckpointSnapshot<T> {
    pub checkpoint_id: u64,
    pub triggered_at_ms: i64,
    pub completed_at_ms: i64,
    pub operator_state_bytes: BTreeMap<String, Vec<u8>>,
    pub input_channel_inflight: Vec<InFlightRecord<T>>,
    pub output_channel_inflight: Vec<InFlightRecord<T>>,
    pub alignment_bypassed_channels: Vec<usize>,
}

impl<T> UnalignedCheckpointSnapshot<T> {
    pub fn total_inflight_records(&self) -> usize {
        self.input_channel_inflight.len() + self.output_channel_inflight.len()
    }
}

pub struct UnalignedCheckpointCoordinator<T> {
    num_input_channels: usize,
    input_buffers: Vec<VecDeque<InFlightRecord<T>>>,
    output_buffer: VecDeque<InFlightRecord<T>>,
    active_checkpoint_id: Option<u64>,
    triggered_at_ms: i64,
    barriers_seen: Vec<bool>,
    captured_input_inflight: Vec<InFlightRecord<T>>,
    captured_output_inflight: Vec<InFlightRecord<T>>,
    bypassed_channels: Vec<usize>,
    completed_snapshots: Vec<UnalignedCheckpointSnapshot<T>>,
}

impl<T: Clone> UnalignedCheckpointCoordinator<T> {
    pub fn new(num_input_channels: usize) -> Result<Self> {
        if num_input_channels == 0 {
            return Err(StreamError::Config("num_input_channels deve ser >= 1".into()));
        }
        Ok(Self {
            num_input_channels,
            input_buffers: vec![VecDeque::new(); num_input_channels],
            output_buffer: VecDeque::new(),
            active_checkpoint_id: None,
            triggered_at_ms: 0,
            barriers_seen: vec![false; num_input_channels],
            captured_input_inflight: Vec::new(),
            captured_output_inflight: Vec::new(),
            bypassed_channels: Vec::new(),
            completed_snapshots: Vec::new(),
        })
    }

    pub fn enqueue_input(&mut self, channel_id: usize, sequence: u64, payload: T) -> Result<()> {
        let buf = self
            .input_buffers
            .get_mut(channel_id)
            .ok_or_else(|| StreamError::Config(format!("canal inválido: {channel_id}")))?;
        let item = InFlightRecord { channel_id, sequence, payload };
        if self.active_checkpoint_id.is_some() && !self.barriers_seen[channel_id] {
            self.captured_input_inflight.push(item.clone());
        }
        buf.push_back(item);
        Ok(())
    }

    pub fn enqueue_output(&mut self, channel_id: usize, sequence: u64, payload: T) {
        self.output_buffer.push_back(InFlightRecord { channel_id, sequence, payload });
    }

    pub fn poll_input(&mut self, channel_id: usize) -> Option<InFlightRecord<T>> {
        self.input_buffers.get_mut(channel_id)?.pop_front()
    }

    pub fn on_first_barrier_unaligned(
        &mut self,
        checkpoint_id: u64,
        first_channel: usize,
        now_ms: i64,
        operator_state_bytes: BTreeMap<String, Vec<u8>>,
    ) -> Result<UnalignedCheckpointSnapshot<T>> {
        if first_channel >= self.num_input_channels {
            return Err(StreamError::Config(format!("canal inválido: {first_channel}")));
        }
        self.active_checkpoint_id = Some(checkpoint_id);
        self.triggered_at_ms = now_ms;
        self.barriers_seen.fill(false);
        self.barriers_seen[first_channel] = true;
        self.captured_input_inflight.clear();
        self.captured_output_inflight.clear();
        self.bypassed_channels.clear();

        for ch in 0..self.num_input_channels {
            if ch != first_channel {
                self.bypassed_channels.push(ch);
            }
            for item in &self.input_buffers[ch] {
                self.captured_input_inflight.push(item.clone());
            }
        }
        for item in &self.output_buffer {
            self.captured_output_inflight.push(item.clone());
        }

        let snap = UnalignedCheckpointSnapshot {
            checkpoint_id,
            triggered_at_ms: now_ms,
            completed_at_ms: now_ms,
            operator_state_bytes,
            input_channel_inflight: self.captured_input_inflight.clone(),
            output_channel_inflight: self.captured_output_inflight.clone(),
            alignment_bypassed_channels: self.bypassed_channels.clone(),
        };
        self.completed_snapshots.push(snap.clone());
        self.active_checkpoint_id = None;
        Ok(snap)
    }

    pub fn restore_from_snapshot(&mut self, snap: &UnalignedCheckpointSnapshot<T>) -> Result<()> {
        for buf in &mut self.input_buffers {
            buf.clear();
        }
        self.output_buffer.clear();
        for item in &snap.input_channel_inflight {
            let buf = self
                .input_buffers
                .get_mut(item.channel_id)
                .ok_or_else(|| StreamError::Checkpoint(format!("canal inválido: {}", item.channel_id)))?;
            buf.push_back(item.clone());
        }
        for item in &snap.output_channel_inflight {
            self.output_buffer.push_back(item.clone());
        }
        Ok(())
    }

    pub fn completed_snapshots(&self) -> &[UnalignedCheckpointSnapshot<T>] {
        &self.completed_snapshots
    }
}
