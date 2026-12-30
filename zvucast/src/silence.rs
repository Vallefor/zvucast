use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

/// Сколько громкости подряд нужно, чтобы снять холд.
pub const RESUME_AFTER: Duration = Duration::from_secs(2);
/// Телеметрия старше этого — как будто её нет.
pub const TELEM_STALE: Duration = Duration::from_secs(10);
/// Сколько непрерывной музыки нужно, чтобы включить усилитель (и сбросить отсчёт тишины).
pub const AMP_ATTACK: Duration = RESUME_AFTER;
/// Сколько тишины подряд гасит усилитель, если у зоны нет своего таймаута.
pub const AMP_RELEASE: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sample {
    Loud,
    Quiet,
    NoData,
}

/// Loud, если любой конечный канал громче порога; иначе Quiet.
/// Нет плеера, просрок телеметрии или оба канала ровно 0.0
/// (level ещё не измерил сигнал) → NoData. Таймер при этом стоит.
pub fn classify(age: Duration, playing: bool, rms_l: f64, rms_r: f64, threshold_db: f64) -> Sample {
    if !playing || age > TELEM_STALE || (rms_l == 0.0 && rms_r == 0.0) {
        return Sample::NoData;
    }
    let loud = |v: f64| v.is_finite() && v > threshold_db;
    if loud(rms_l) || loud(rms_r) {
        Sample::Loud
    } else {
        Sample::Quiet
    }
}

/// Музыка на источнике: любой конечный канал громче порога.
/// «Старт» сюда не входит. Оба канала ровно 0.0 — замера ещё нет.
/// Просроченная телеметрия — музыки нет.
pub fn source_has_music(age: Duration, rms_l: f64, rms_r: f64, threshold_db: f64) -> bool {
    source_has_music_channels(age, rms_l, rms_r, threshold_db, true, true)
}

/// То же, но только по тем каналам источника, которые реально заведены на колонку.
pub fn source_has_music_channels(
    age: Duration,
    rms_l: f64,
    rms_r: f64,
    threshold_db: f64,
    listen_l: bool,
    listen_r: bool,
) -> bool {
    if (!listen_l && !listen_r) || age > TELEM_STALE || (rms_l == 0.0 && rms_r == 0.0) {
        return false;
    }
    let loud = |v: f64| v.is_finite() && v > threshold_db;
    (listen_l && loud(rms_l)) || (listen_r && loud(rms_r))
}

/// Таймаут выключения усилителя по настройке тишины зоны.
/// Если холд тишины зоны выключен (`0`), остаётся запасной `AMP_RELEASE`.
pub fn amp_release_for(silence_timeout_s: u64) -> Duration {
    if silence_timeout_s == 0 {
        AMP_RELEASE
    } else {
        Duration::from_secs(silence_timeout_s)
    }
}

/// Максимальный разрыв между соседними громкими замерами телеметрии,
/// чтобы считать музыку непрерывной (покрывает период 1 с и старых агентов с 2 с).
const AMP_SAMPLE_GAP: Duration = Duration::from_secs(3);

/// Усилитель колонки. Включается только после `AMP_ATTACK` непрерывной музыки
/// (по реальным меткам прихода телеметрии, чтобы одиночный фантомный пакет
/// не мог поднять усилитель), и гаснет после `release` тишины.
/// Короткий всплеск короче `AMP_ATTACK` не включает усилитель и не сбрасывает
/// уже идущий отсчёт тишины до выключения.
#[derive(Debug, Clone, Default)]
pub struct AmpFollow {
    on: bool,
    loud_since: Option<Instant>,
    last_loud: Option<Instant>,
    quiet_since: Option<Instant>,
}

impl AmpFollow {
    pub fn step(&mut self, now: Instant, music_at: Option<Instant>, release: Duration) -> bool {
        let hold = if release.is_zero() { AMP_RELEASE } else { release };
        if let Some(sample_at) = music_at {
            if let Some(prev) = self.last_loud {
                if sample_at.saturating_duration_since(prev) > AMP_SAMPLE_GAP {
                    self.loud_since = Some(sample_at);
                }
            }
            self.last_loud = Some(sample_at);
            let since = *self.loud_since.get_or_insert(sample_at);
            if sample_at.saturating_duration_since(since) >= AMP_ATTACK {
                self.on = true;
                self.quiet_since = None;
            }
        } else {
            self.loud_since = None;
            self.last_loud = None;
            if self.on {
                let since = *self.quiet_since.get_or_insert(now);
                if now.duration_since(since) >= hold {
                    self.on = false;
                    self.quiet_since = None;
                }
            }
        }
        self.on
    }
}

/// Несколько источников одной зоны. Громкий любой — зона жива.
/// Тихий без громких копит холд. Данных нет, только если молчат все.
pub fn fold_samples(samples: &[Sample]) -> Sample {
    if samples.iter().any(|s| *s == Sample::Loud) {
        Sample::Loud
    } else if samples.iter().any(|s| *s == Sample::Quiet) {
        Sample::Quiet
    } else {
        Sample::NoData
    }
}

/// Часы одной зоны: тишина копит холд, громкость его снимает.
#[derive(Debug, Clone, Default)]
pub struct ZoneClock {
    pub held: bool,
    silence_since: Option<Instant>,
    loud_since: Option<Instant>,
}

impl ZoneClock {
    /// `true`, если `held` изменился.
    pub fn step(&mut self, now: Instant, sample: Sample, timeout: Duration) -> bool {
        if timeout.is_zero() {
            let was = self.held;
            *self = Self::default();
            return was;
        }
        match sample {
            Sample::NoData => false,
            Sample::Loud => {
                self.silence_since = None;
                if !self.held {
                    self.loud_since = None;
                    false
                } else {
                    let since = *self.loud_since.get_or_insert(now);
                    if now.duration_since(since) >= RESUME_AFTER {
                        self.held = false;
                        self.loud_since = None;
                        true
                    } else {
                        false
                    }
                }
            }
            Sample::Quiet => {
                self.loud_since = None;
                if self.held {
                    false
                } else {
                    let since = *self.silence_since.get_or_insert(now);
                    if now.duration_since(since) >= timeout {
                        self.held = true;
                        true
                    } else {
                        false
                    }
                }
            }
        }
    }
}

pub struct ZoneTick {
    pub id: String,
    pub active: bool,
    pub timeout: Duration,
    pub sample: Sample,
}

/// Часы всех зон. Id, которых нет во входе `recompute`, выкидываются.
#[derive(Debug, Default)]
pub struct SilenceBook {
    clocks: HashMap<String, ZoneClock>,
}

impl SilenceBook {
    /// Id зон, которые сейчас в холде.
    pub fn recompute(&mut self, now: Instant, zones: &[ZoneTick]) -> HashSet<String> {
        let mut seen = HashSet::new();
        let mut held = HashSet::new();
        for z in zones {
            seen.insert(z.id.clone());
            if !z.active {
                self.clocks.insert(z.id.clone(), ZoneClock::default());
                continue;
            }
            let clock = self.clocks.entry(z.id.clone()).or_default();
            clock.step(now, z.sample, z.timeout);
            if clock.held {
                held.insert(z.id.clone());
            }
        }
        self.clocks.retain(|id, _| seen.contains(id));
        held
    }
}

/// Член выкидывается, если его владелец в `held`.
/// Пустой список по tx в результат не кладётся.
pub fn apply_silence(
    assigned: HashMap<String, Vec<String>>,
    owners: &HashMap<String, String>,
    held: &HashSet<String>,
) -> HashMap<String, Vec<String>> {
    let mut out = HashMap::new();
    for (tx, members) in assigned {
        let kept: Vec<String> = members
            .into_iter()
            .filter(|m| owners.get(m).is_none_or(|z| !held.contains(z)))
            .collect();
        if !kept.is_empty() {
            out.insert(tx, kept);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};
    use std::time::{Duration, Instant};

    #[test]
    fn classify_loud_quiet_and_nodata() {
        let fresh = Duration::from_secs(1);
        let stale = Duration::from_secs(11);
        assert_eq!(classify(fresh, true, -40.0, -90.0, -60.0), Sample::Loud);
        assert_eq!(classify(fresh, true, -90.0, f64::NEG_INFINITY, -60.0), Sample::Quiet);
        assert_eq!(classify(fresh, false, -10.0, -10.0, -60.0), Sample::NoData);
        assert_eq!(classify(stale, true, -90.0, -90.0, -60.0), Sample::NoData);
        assert_eq!(classify(fresh, true, 0.0, -90.0, -60.0), Sample::Loud);
        assert_eq!(classify(fresh, true, 0.0, 0.0, -60.0), Sample::NoData);
    }

    #[test]
    fn source_music_is_any_channel_without_start() {
        let fresh = Duration::from_secs(1);
        let stale = Duration::from_secs(11);
        assert!(source_has_music(fresh, -20.0, -90.0, -60.0));
        assert!(source_has_music(fresh, -90.0, -20.0, -60.0));
        assert!(source_has_music(fresh, -59.9, -90.0, -60.0));
        assert!(!source_has_music(fresh, -60.0, -90.0, -60.0));
        assert!(!source_has_music(fresh, -90.0, -90.0, -90.0));
        assert!(!source_has_music(fresh, -90.0, -90.0, -60.0));
        assert!(!source_has_music(fresh, 0.0, 0.0, -60.0));
        assert!(!source_has_music(stale, -10.0, -10.0, -60.0));
        assert!(!source_has_music(fresh, f64::NAN, -90.0, -60.0));
    }

    #[test]
    fn source_music_respects_routed_channels() {
        let fresh = Duration::from_secs(1);
        assert!(source_has_music_channels(fresh, -20.0, -90.0, -60.0, true, false));
        assert!(!source_has_music_channels(fresh, -90.0, -20.0, -60.0, true, false));
        assert!(source_has_music_channels(fresh, -90.0, -20.0, -60.0, false, true));
        assert!(!source_has_music_channels(fresh, -20.0, -90.0, -60.0, false, true));
        assert!(!source_has_music_channels(fresh, -10.0, -10.0, -60.0, false, false));
    }

    #[test]
    fn amp_requires_two_seconds_of_music_and_ignores_phantom_blips() {
        let mut gate = AmpFollow::default();
        let t0 = Instant::now();
        // Тишина держит выход выключенным.
        assert!(!gate.step(t0, None, AMP_RELEASE));

        // Одиночный пакет телеметрии (фантомный щелчок) не включает усилитель,
        // даже если он держится в кеше дольше 2 секунд без нового замера.
        assert!(!gate.step(t0, Some(t0), AMP_RELEASE));
        assert!(!gate.step(t0 + Duration::from_secs(1), Some(t0), AMP_RELEASE));
        assert!(!gate.step(t0 + Duration::from_secs(3), Some(t0), AMP_RELEASE));

        // Короткий звук (< 2 с) сбрасывается тишиной и не включает усилитель.
        assert!(!gate.step(t0 + Duration::from_secs(4), Some(t0 + Duration::from_secs(4)), AMP_RELEASE));
        assert!(!gate.step(t0 + Duration::from_secs(5), Some(t0 + Duration::from_secs(5)), AMP_RELEASE));
        assert!(!gate.step(t0 + Duration::from_secs(6), None, AMP_RELEASE));

        // Непрерывная музыка >= 2 с по свежим замерам включает усилитель.
        let t_play = t0 + Duration::from_secs(10);
        assert!(!gate.step(t_play, Some(t_play), AMP_RELEASE));
        assert!(!gate.step(t_play + Duration::from_secs(1), Some(t_play + Duration::from_secs(1)), AMP_RELEASE));
        assert!(gate.step(t_play + AMP_ATTACK, Some(t_play + AMP_ATTACK), AMP_RELEASE));

        // Тишина начинает отсчёт. Фантомный щелчок (< 2 с) посреди тишины
        // НЕ сбрасывает таймер выключения.
        let t_quiet = t_play + Duration::from_secs(5);
        assert!(gate.step(t_quiet, None, AMP_RELEASE));
        let t_blip = t_quiet + Duration::from_secs(120);
        assert!(gate.step(t_blip, Some(t_blip), AMP_RELEASE));
        assert!(gate.step(t_blip + Duration::from_secs(1), None, AMP_RELEASE));
        assert!(
            !gate.step(t_quiet + AMP_RELEASE, None, AMP_RELEASE),
            "фантомный щелчок не должен сбрасывать отсчёт тишины"
        );

        // Повторное включение снова требует >= 2 с музыки.
        let t_again = t_quiet + AMP_RELEASE + Duration::from_secs(10);
        assert!(!gate.step(t_again, Some(t_again), AMP_RELEASE));
        assert!(gate.step(t_again + AMP_ATTACK, Some(t_again + AMP_ATTACK), AMP_RELEASE));
    }

    #[test]
    fn amp_uses_zone_release_and_cancels_countdown_on_real_music() {
        let mut gate = AmpFollow::default();
        let t0 = Instant::now();
        let release = Duration::from_secs(60);
        assert!(!gate.step(t0, Some(t0), release));
        assert!(gate.step(t0 + AMP_ATTACK, Some(t0 + AMP_ATTACK), release));

        let t_q = t0 + Duration::from_secs(10);
        assert!(gate.step(t_q, None, release));
        // Через 30 с музыка реально вернулась (> 2 с) — отсчёт тишины сброшен.
        let t_res = t_q + Duration::from_secs(30);
        assert!(gate.step(t_res, Some(t_res), release));
        assert!(gate.step(t_res + AMP_ATTACK, Some(t_res + AMP_ATTACK), release));
        // После новой паузы гаснет через 60 с от новой тишины, не от старой.
        let t_q2 = t_res + Duration::from_secs(5);
        assert!(gate.step(t_q2, None, release));
        assert!(gate.step(t_q + release, None, release), "старый таймер должен быть сброшен");
        assert!(!gate.step(t_q2 + release, None, release));
        // Нулевой таймаут зоны откатывается на AMP_RELEASE (5 минут).
        assert_eq!(amp_release_for(0), AMP_RELEASE);
        assert_eq!(amp_release_for(60), Duration::from_secs(60));
    }

    #[test]
    fn quiet_feed_does_not_hold_a_loud_line() {
        let samples = vec![
            classify(Duration::from_secs(0), true, -10.0, -10.0, -60.0),
            classify(Duration::from_secs(0), true, -90.0, -90.0, -60.0),
        ];
        assert_eq!(fold_samples(&samples), Sample::Loud);
    }

    #[test]
    fn one_loud_source_keeps_the_zone_awake() {
        assert_eq!(
            fold_samples(&[Sample::Quiet, Sample::Loud, Sample::NoData]),
            Sample::Loud
        );
        assert_eq!(fold_samples(&[Sample::Quiet, Sample::NoData]), Sample::Quiet);
        assert_eq!(fold_samples(&[Sample::NoData, Sample::NoData]), Sample::NoData);
        assert_eq!(fold_samples(&[]), Sample::NoData);
    }

    #[test]
    fn hold_after_timeout_and_resume_after_two_seconds() {
        let mut c = ZoneClock::default();
        let t0 = Instant::now();
        assert!(!c.step(t0, Sample::Quiet, Duration::from_secs(300)));
        assert!(c.step(t0 + Duration::from_secs(300), Sample::Quiet, Duration::from_secs(300)));
        assert!(c.held);
        assert!(!c.step(t0 + Duration::from_secs(301), Sample::Loud, Duration::from_secs(300)));
        assert!(c.held, "один громкий сэмпл ещё не 2 секунды");
        assert!(c.step(t0 + Duration::from_secs(303), Sample::Loud, Duration::from_secs(300)));
        assert!(!c.held);
    }

    #[test]
    fn quiet_blip_resets_resume() {
        let mut c = ZoneClock { held: true, ..ZoneClock::default() };
        let t0 = Instant::now();
        c.step(t0, Sample::Loud, Duration::from_secs(300));
        c.step(t0 + Duration::from_secs(1), Sample::Quiet, Duration::from_secs(300));
        assert!(c.held);
        assert!(!c.step(t0 + Duration::from_secs(2), Sample::Loud, Duration::from_secs(300)));
    }

    #[test]
    fn zero_timeout_never_holds_and_clears() {
        let mut c = ZoneClock { held: true, ..ZoneClock::default() };
        let t0 = Instant::now();
        assert!(c.step(t0, Sample::Quiet, Duration::ZERO));
        assert!(!c.held);
    }

    #[test]
    fn nodata_does_not_move_the_clock() {
        let mut c = ZoneClock::default();
        let t0 = Instant::now();
        c.step(t0, Sample::Quiet, Duration::from_secs(10));
        assert!(!c.step(t0 + Duration::from_secs(100), Sample::NoData, Duration::from_secs(10)));
        assert!(!c.held);
    }

    #[test]
    fn book_two_zones_one_tx_and_inactive_clears() {
        let mut book = SilenceBook::default();
        let t0 = Instant::now();
        let tick = |id: &str, active: bool, secs: u64, sample: Sample| ZoneTick {
            id: id.into(), active, timeout: Duration::from_secs(secs), sample,
        };
        let held = book.recompute(t0, &[
            tick("A", true, 60, Sample::Quiet),
            tick("B", true, 300, Sample::Quiet),
        ]);
        assert!(held.is_empty());
        let held = book.recompute(t0 + Duration::from_secs(60), &[
            tick("A", true, 60, Sample::Quiet),
            tick("B", true, 300, Sample::Quiet),
        ]);
        assert_eq!(held, HashSet::from(["A".into()]));
        let held = book.recompute(t0 + Duration::from_secs(61), &[
            tick("A", false, 60, Sample::Quiet),
            tick("B", true, 300, Sample::Quiet),
        ]);
        assert!(held.is_empty(), "Stop снимает холд");
    }

    #[test]
    fn apply_silence_drops_only_held_owner() {
        let assigned = HashMap::from([
            ("tx1".into(), vec!["r1".into(), "r2".into()]),
        ]);
        let owners = HashMap::from([
            ("r1".into(), "A".into()),
            ("r2".into(), "B".into()),
        ]);
        let held = HashSet::from(["A".into()]);
        let out = apply_silence(assigned, &owners, &held);
        assert_eq!(out["tx1"], vec!["r2".to_string()]);
    }
}
