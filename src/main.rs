use std::{
    io::IsTerminal,
    process::ExitCode,
    sync::mpsc,
    thread::{self, sleep},
    time::Duration,
};

use anyhow::{Context, Error, anyhow, bail};
use argh::FromArgs;
use chrono::{DateTime, Local, TimeDelta};
use colored::Colorize;
use rumqttc::{Event, Packet, QoS};
use serde::Deserialize;
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
};

/// logqtt consumer client
#[derive(FromArgs)]
struct Args {
    /// broker host (default: 127.0.0.1)
    #[argh(
        option,
        short = 'b',
        long = "broker",
        default = "String::from(\"127.0.0.1\")"
    )]
    broker: String,

    /// broker port (default: 1883)
    #[argh(option, short = 'p', long = "port", default = "1883")]
    port: u16,

    /// max log level, either: emergency, alert, critical, error, warning, notice, info, debug (default: info)
    #[argh(
        option,
        short = 'l',
        long = "level",
        default = "String::from(\"info\")"
    )]
    log_level: String,

    /// filter on particular hostnames; can repeat; leave empty for wildcard
    #[argh(option, short = 'h', long = "host")]
    hosts: Vec<String>,

    /// base topic (default: logqttv1)
    #[argh(
        option,
        short = 't',
        long = "base-topic",
        default = "String::from(\"logqttv1\")"
    )]
    base_topic: String,

    /// MQTT ID (default: hostname)
    #[argh(option, long = "id", default = "hostname()")]
    id: String,

    /// suppress color (done automatically if not run in TTY)
    #[argh(switch, long = "no-color")]
    no_color: bool,
}

const LEVELS: &[&str] = &[
    "emergency",
    "alert",
    "critical",
    "error",
    "warning",
    "notice",
    "info",
    "debug",
];

fn main() -> ExitCode {
    let args: Args = argh::from_env();
    match run(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("logqtt-client: fatal error: {}", err.expand_display());
            ExitCode::FAILURE
        }
    }
}

fn run(args: Args) -> Result<(), Error> {
    let use_color = if std::io::stdout().is_terminal() {
        !args.no_color
    } else {
        false
    };

    let levels = levels(&args.log_level);
    if levels.len() == 0 {
        bail!("Invalid level specified: {}", args.log_level);
    }

    let (client, mut connection) = rumqttc::Client::new(
        rumqttc::MqttOptions::new(args.id, args.broker, args.port),
        32,
    );

    for topic in topics(args.base_topic, &args.hosts, levels) {
        client
            .subscribe(&topic, QoS::AtMostOnce)
            .with_context(|| format!("failed to subscribe to {}", topic))?
    }

    let (close_tx, close_rx) = mpsc::channel();
    thread::spawn(move || {
        let mut signals =
            Signals::new([SIGINT, SIGTERM]).expect("failed to obtain handle to close signals");
        let _ = signals.forever().next();
        close_tx
            .send(())
            .expect("failed to send internal close signal");
    });

    loop {
        match connection.recv_timeout(Duration::from_millis(10)) {
            Ok(Ok(event)) => {
                if let Event::Incoming(Packet::Publish(msg)) = event {
                    let mut topic_tokens = msg.topic.split("/");
                    let _ = topic_tokens
                        .next()
                        .ok_or(anyhow!("maformed message: missing base topic"))?;
                    let host = topic_tokens
                        .next()
                        .ok_or(anyhow!("maformed message: missing host"))?;
                    let unit = topic_tokens
                        .next()
                        .ok_or(anyhow!("maformed message: missing unit"))?;
                    let level = topic_tokens
                        .next()
                        .ok_or(anyhow!("maformed message: missing level"))?;
                    if let Some(_) = topic_tokens.next() {
                        bail!("malformed message: extra topic tokens")
                    }

                    let payload: MessagePayload = serde_json::from_str(
                        std::str::from_utf8(&msg.payload)
                            .context("malformed message: non-UTF-8 characters in payload")?,
                    )
                    .context("malformed message: unexpected JSON structure")?;

                    // let timestamp: NaiveDateTime = UNIX_EPOCH.checked_add(Duration::from_micros(payload.timestamp)).ok_or("time overflow")?;
                    let timestamp: DateTime<Local> = DateTime::UNIX_EPOCH
                        .checked_add_signed(TimeDelta::microseconds(
                            payload.timestamp.try_into().context("time overflow")?,
                        ))
                        .map(|t| t.into())
                        .ok_or(anyhow!("time overflow"))?;

                    print_log_line(host, unit, payload.message.as_str(), timestamp, level, use_color);
                }
            }
            Ok(Err(err)) => return Err(err).context("MQTT connection errored out"),
            Err(rumqttc::RecvTimeoutError::Disconnected) => bail!("MQTT client disconnected"),
            Err(rumqttc::RecvTimeoutError::Timeout) => (),
        }

        match close_rx.try_recv() {
            Ok(()) => return Ok(()),
            Err(mpsc::TryRecvError::Disconnected) => bail!("Signal task down"),
            Err(mpsc::TryRecvError::Empty) => (),
        }
    }
}

#[derive(Deserialize)]
struct MessagePayload {
    message: String,
    timestamp: u64,
}

fn print_log_line(
    host: impl ToString + Colorize,
    unit: impl std::fmt::Display,
    message: impl ToString + Colorize,
    timestamp: DateTime<Local>,
    level: impl ToString + AsRef<str>,
    use_color: bool,
) {
    let level = level.to_string().to_uppercase();
    let level = if use_color {
        match level.as_ref() {
            "EMERGENCY" | "ALERT" | "CRITICAL" | "ERROR" => level.red().bold(),
            "WARNING" | "NOTICE" => level.yellow().bold(),
            "DEBUG" => level.white().dimmed(),
            "INFO" => level.green().bold(),
            _ => level.bright_purple().bold()
        }
        .to_string()
    } else {
        level.to_string()
    };

    let message = if level == "DEBUG" {
        message.white().dimmed().to_string()
    } else {
        message.to_string()
    };

    let host = if use_color {
        host.bold().to_string()
    } else {
        host.to_string()
    };

    println!(
        "{} [{}] [{}] [{}]: {}",
        timestamp.format("%b %d %H:%M:%S"),
        host,
        unit,
        level,
        message
    );
}

fn levels(max_level: &str) -> &[&'static str] {
    let mut level_span = 0;
    for (i, level) in LEVELS.iter().enumerate() {
        if max_level == *level {
            level_span = i + 1;
            break;
        }
    }

    &LEVELS[..level_span]
}

fn topics(
    base_topic: impl AsRef<str>,
    hosts: &[impl AsRef<str>],
    levels: &[impl AsRef<str>],
) -> Vec<String> {
    if hosts.len() == 0 && levels.len() == LEVELS.len() {
        return vec![format!("{}/#", base_topic.as_ref())];
    }

    let host_topic_templates = if hosts.len() == 0 {
        vec![format!("{}/+/+", base_topic.as_ref())]
    } else {
        let mut host_topic_templates = Vec::with_capacity(hosts.len());
        for host in hosts {
            host_topic_templates.push(format!("{}/{}/+", base_topic.as_ref(), host.as_ref()));
        }
        host_topic_templates
    };

    let topics = if levels.len() == LEVELS.len() {
        let mut topics = Vec::with_capacity(host_topic_templates.len());
        for host_topic_template in host_topic_templates {
            topics.push(format!("{}/+", host_topic_template));
        }
        topics
    } else {
        let mut topics = Vec::with_capacity(host_topic_templates.len() * levels.len());
        for host_topic_template in host_topic_templates {
            for level in levels {
                topics.push(format!("{}/{}", host_topic_template, level.as_ref()));
            }
        }
        topics
    };

    topics
}

fn hostname() -> String {
    whoami::fallible::hostname().expect("failed to get hostname")
}

trait ErrorExpansion {
    fn expand_display(&self) -> String;
}

impl ErrorExpansion for anyhow::Error {
    fn expand_display(&self) -> String {
        let mut msg = self.to_string();
        for (_, e) in std::iter::successors(self.source(), |e| e.source()).enumerate() {
            msg.push_str(&format!("; caused by {}", e));
        }

        msg
    }
}
