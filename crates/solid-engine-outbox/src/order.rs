//! Arguments of the commands for one source: those that follow `--outbox <name>`.

use crate::reconcile::Restored;

pub const USAGE: &str = "
       solid-engine-server --config solid-engine.toml --outbox <name of a source>
         [--attach [--replace <engine> (--former-directory <directory> | --isolated <how>)] | --release | --reconcile (engine | source | both)]
         [--jobs-without-row (keep | drop)] [--confirm <identity of the source>]";

/// What an operator asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Says what both sides have.
    Show,
    /// Takes a source that belongs to nobody.
    Attach,
    /// Takes it from an engine that will never serve it again.
    Replace { engine: String, proof: Proof },
    /// Gives it back.
    Release,
    /// Goes on after a restore.
    Reconcile(Restored),
}

/// Why the former engine is out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Proof {
    /// Its directory: no server uses it, and the command writes there that another engine has the source.
    Directory(String),
    /// What the operator says. It is a statement, not a proof.
    Isolated(String),
}

/// A command, with what the operator has already answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Order {
    pub action: Action,
    /// What becomes of the jobs without a row. True if they run.
    pub keep: Option<bool>,
    /// Identity of the source, repeated.
    pub confirmation: Option<String>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Arguments {
    actions: Vec<Action>,
    replace: Option<String>,
    proofs: Vec<Proof>,
    keep: Option<bool>,
}

impl Arguments {
    /// Reads an argument, with its value if it needs one. False if it is not one of these.
    pub fn read(
        &mut self,
        argument: &str,
        value: impl FnOnce() -> Option<String>,
    ) -> Result<bool, String> {
        let value = || value().ok_or_else(|| format!("{argument} requires a value"));
        let other = |value: &str| Err(format!("{argument} {value}: unknown value"));
        match argument {
            "--attach" => self.actions.push(Action::Attach),
            "--release" => self.actions.push(Action::Release),
            "--reconcile" => self.actions.push(Action::Reconcile(match &*value()? {
                "engine" => Restored::Engine,
                "source" => Restored::Source,
                "both" => Restored::Both,
                value => return other(value),
            })),
            "--replace" => self.replace = Some(value()?),
            "--former-directory" => self.proofs.push(Proof::Directory(value()?)),
            "--isolated" => self.proofs.push(Proof::Isolated(value()?)),
            "--jobs-without-row" => {
                self.keep = Some(match &*value()? {
                    "keep" => true,
                    "drop" => false,
                    value => return other(value),
                });
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// The command that they describe together.
    pub fn order(mut self, confirmation: Option<String>) -> Result<Order, String> {
        if self.actions.len() > 1 {
            return Err("one action at a time: --attach, --release or --reconcile".into());
        }
        let action = self.actions.pop().unwrap_or(Action::Show);
        let action = match (action, self.replace) {
            (Action::Attach, Some(engine)) => {
                let proof = self.proofs.pop().filter(|_| self.proofs.is_empty());
                let proof = proof.ok_or(
                    "--replace requires --former-directory or --isolated: nothing else keeps the former engine out",
                )?;
                Action::Replace { engine, proof }
            }
            (_, Some(_)) => return Err("--replace is only for --attach".into()),
            (_, None) if !self.proofs.is_empty() => {
                return Err("--former-directory and --isolated are only for --replace".into());
            }
            (action, None) => action,
        };
        if self.keep.is_some() && matches!(action, Action::Show | Action::Release) {
            return Err("--jobs-without-row is only for --attach and --reconcile".into());
        }
        if confirmation.is_some() && action == Action::Show {
            return Err("--confirm requires an action".into());
        }
        Ok(Order {
            action,
            keep: self.keep,
            confirmation,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(line: &str) -> Result<Order, String> {
        let mut words = line.split(' ').filter(|w| !w.is_empty()).map(String::from);
        let (mut arguments, mut confirmation) = (Arguments::default(), None);
        while let Some(word) = words.next() {
            if word == "--confirm" {
                confirmation = words.next();
            } else if !arguments.read(&word, || words.next())? {
                return Err(format!("unknown: {word}"));
            }
        }
        arguments.order(confirmation)
    }

    #[test]
    fn the_arguments_describe_one_order() {
        let replace = |proof| Action::Replace {
            engine: "e".into(),
            proof,
        };
        let actions = [
            ("", Action::Show),
            ("--attach", Action::Attach),
            ("--release", Action::Release),
            ("--reconcile engine", Action::Reconcile(Restored::Engine)),
            ("--reconcile source", Action::Reconcile(Restored::Source)),
            ("--reconcile both", Action::Reconcile(Restored::Both)),
            (
                "--attach --replace e --former-directory d",
                replace(Proof::Directory("d".into())),
            ),
            (
                "--isolated off --replace e --attach",
                replace(Proof::Isolated("off".into())),
            ),
        ];
        for (line, action) in actions {
            let expected = |keep, confirmation| Order {
                action: action.clone(),
                keep,
                confirmation,
            };
            assert_eq!(order(line), Ok(expected(None, None)), "{line}");
            let found = order(&format!("{line} --confirm s"));
            match action {
                Action::Show => assert!(found.is_err()),
                _ => assert_eq!(found, Ok(expected(None, Some("s".into()))), "{line}"),
            }
            for (value, keep) in [("keep", true), ("drop", false)] {
                let found = order(&format!("{line} --jobs-without-row {value}"));
                match action {
                    Action::Show | Action::Release => assert!(found.is_err(), "{line}"),
                    _ => assert_eq!(found, Ok(expected(Some(keep), None)), "{line}"),
                }
            }
        }
    }

    #[test]
    fn anything_else_is_refused() {
        let refused = [
            ("--attach --release", "one action at a time"),
            ("--attach --attach", "one action at a time"),
            (
                "--reconcile engine --reconcile source",
                "one action at a time",
            ),
            ("--reconcile", "--reconcile requires a value"),
            ("--reconcile Engine", "--reconcile Engine: unknown value"),
            ("--reconcile both --jobs-without-row", "requires a value"),
            ("--reconcile both --jobs-without-row yes", "unknown value"),
            ("--attach --replace", "--replace requires a value"),
            (
                "--attach --replace e",
                "requires --former-directory or --isolated",
            ),
            (
                "--attach --replace e --former-directory d --isolated off",
                "requires --former-directory or --isolated",
            ),
            ("--replace e --isolated off", "only for --attach"),
            ("--release --replace e --isolated off", "only for --attach"),
            (
                "--reconcile both --replace e --isolated off",
                "only for --attach",
            ),
            ("--attach --isolated off", "only for --replace"),
            ("--former-directory d", "only for --replace"),
            ("--anything", "unknown: --anything"),
        ];
        for (line, why) in refused {
            let e = order(line).unwrap_err();
            assert!(e.contains(why), "{line}: {e}");
        }
    }
}
