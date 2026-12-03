use super::{GuestCall, HostState};
use anyhow::{Result, ensure};
use std::time::Duration;
use tokio::time::{Instant, sleep_until};
use wasmtime::{Instance, Store, TypedFunc};

pub(super) struct GuestTimer {
    callback: TypedFunc<u64, ()>,
    period: Duration,
}

pub(super) struct RunningTimer {
    timer: GuestTimer,
    schedule: Schedule,
}

struct Schedule {
    period: Duration,
    ready: Instant,
    due: Instant,
}

impl Schedule {
    fn new(ready: Instant, period: Duration) -> Self {
        Self {
            period,
            ready,
            due: ready + period,
        }
    }

    fn advance(&mut self, now: Instant) -> u64 {
        let elapsed = now.duration_since(self.ready).as_millis() as u64;
        let period = self.period.as_millis() as u64;
        self.due = self.ready + Duration::from_millis(elapsed - elapsed % period + period);
        elapsed
    }
}

impl GuestTimer {
    pub(super) async fn resolve(
        instance: &Instance,
        store: &mut Store<HostState>,
    ) -> Result<Option<Self>> {
        if instance.get_export(&mut *store, "on_tick").is_none()
            && instance
                .get_export(&mut *store, "nx_tick_period_ms")
                .is_none()
        {
            return Ok(None);
        }
        let callback = instance
            .get_typed_func::<u64, ()>(&mut *store, "on_tick")
            .map_err(|error| anyhow::anyhow!("expected on_tick: (i64) -> (): {error}"))?;
        let period = instance
            .get_typed_func::<(), u32>(&mut *store, "nx_tick_period_ms")
            .map_err(|error| anyhow::anyhow!("expected nx_tick_period_ms: () -> i32: {error}"))?
            .call_async(store, ())
            .await
            .map_err(|error| anyhow::anyhow!("nx_tick_period_ms failed: {error}"))?;
        ensure!(
            (10..=86_400_000).contains(&period),
            "tick period must be 10..=86400000 ms"
        );
        Ok(Some(Self {
            callback,
            period: Duration::from_millis(period.into()),
        }))
    }

    pub(super) fn start(self) -> RunningTimer {
        RunningTimer {
            schedule: Schedule::new(Instant::now(), self.period),
            timer: self,
        }
    }

    pub(super) async fn next(timer: &mut Option<RunningTimer>) -> GuestCall {
        let Some(timer) = timer else {
            return std::future::pending().await;
        };
        sleep_until(timer.schedule.due).await;
        let elapsed = timer.schedule.advance(Instant::now());
        GuestCall::Tick(timer.timer.callback.clone(), elapsed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_tick_skips_backlog_without_drifting() {
        let ready = Instant::now();
        let period = Duration::from_millis(10);
        let mut schedule = Schedule::new(ready, period);
        assert_eq!(schedule.due, ready + period);
        assert_eq!(schedule.advance(ready + Duration::from_millis(107)), 107);
        assert_eq!(schedule.due, ready + period * 11);
        assert_eq!(schedule.advance(schedule.due), 110);
        assert_eq!(schedule.due, ready + period * 12);
    }
}
