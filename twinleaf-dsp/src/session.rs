//! A spec that is running and can be changed while it runs.
//!
//! The spec's text is the one source of truth. Setting a param does not
//! reach into the graph. It replaces the param's literal in the text, checks
//! the text again, and runs what that gives. So the text a session hands
//! back always says what is running, and a change made through a slider, an
//! RPC or an editor is the same change.
//!
//! A text that does not check is not taken. The session keeps running the
//! last one that did, and reports what was wrong with the new one.
//!
//! A change restarts only what it changes. Each node of the new text that
//! computes what a node of the old one did, from the same sources, keeps its
//! state. Retuning a band-pass resets it and what it feeds, and leaves the
//! notch ahead of it as it was.
//!
//! A source need not say what its stream is. The session notes each stream
//! as its first samples arrive, and a text that names one is checked against
//! what the device says of it. Until a stream it names has been seen, such a
//! text is held. It is the session's text, and nothing runs. It is checked
//! again as each stream appears, and runs once it checks.

use crate::lang::check::Op;
use crate::lang::check::Param;
use crate::lang::diag::code;
use crate::lang::{self, Diagnostic, Program, Severity, Streams};
use crate::library::Library;
use crate::lower::whole_run_calls;
use crate::run::{stream_of, Emitted, OutputInfo, Pipeline, RunError, RunOptions};
use twinleaf::data::{SampleBatch, StreamKey, StreamMetadataSnapshot};

/// Why a param was not set.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum SetError {
    #[error("the spec has no param `{0}`")]
    Unknown(String),
    #[error("`{name}` cannot be {value}: its range is {low} to {high}")]
    OutOfRange {
        name: String,
        value: f64,
        low: f64,
        high: f64,
    },
    #[error("`{name}` cannot be {value}")]
    NotANumber { name: String, value: f64 },
    /// The spec no longer checks with the new value, as when a frequency
    /// would pass the Nyquist limit of its signal.
    #[error("`{name}` cannot be {value}: {reason}")]
    Rejected {
        name: String,
        value: f64,
        reason: String,
    },
}

pub struct Session {
    source: String,
    options: RunOptions,
    whence: &'static str,
    pipeline: Pipeline,
    /// How many texts this session has run. A change of text is a change of
    /// outputs, as far as anyone watching them can assume.
    revision: u64,
    /// The streams seen so far, which is where a source finds whatever it
    /// does not state.
    streams: Streams,
    /// Each stream as its device last described it, in the order they were
    /// first seen. A text that starts to run after its streams were seen is
    /// told of them from here.
    noted: Vec<(StreamKey, StreamMetadataSnapshot)>,
    /// Why the text is held and not running. That is the streams it names
    /// that have not been seen, or what was wrong with it once they were.
    /// Empty for a text that checks.
    held: Vec<Diagnostic>,
}

impl Session {
    /// Starts a session on `source`, which must check as far as can be told.
    /// A source that names a stream not seen yet is taken, and the text is
    /// held until the stream is.
    pub fn open(
        source: String,
        options: RunOptions,
        whence: &'static str,
    ) -> Result<Self, Vec<Diagnostic>> {
        // A session's params are set through its text and nowhere else.
        let options = RunOptions {
            set: Vec::new(),
            ..options
        };
        let streams = Streams::new();
        let (program, held) = match checked(&source, &options.library, &streams) {
            Ok(program) => (program, Vec::new()),
            Err(unchecked) if unchecked.only_unseen() => (unchecked.program, unchecked.diagnostics),
            Err(unchecked) => return Err(unchecked.beyond_unseen()),
        };
        let pipeline = pipeline(&program, &options, whence)?;
        Ok(Self {
            source,
            options,
            whence,
            pipeline,
            revision: 1,
            streams,
            noted: Vec::new(),
            held,
        })
    }

    /// The spec as it is running now.
    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn program(&self) -> &Program {
        self.pipeline.program()
    }

    pub fn params(&self) -> &[Param] {
        &self.program().params
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Replaces the spec. A text that does not check, or that checks and
    /// cannot be built over the streams the running one reads, changes
    /// nothing and is answered with what is wrong with it.
    ///
    /// A text that names a stream not seen yet is refused while a graph is
    /// running, since the streams are then known and it is not one of them.
    /// While nothing runs it is taken and held, as the first text is.
    pub fn replace(&mut self, source: String) -> Result<(), Vec<Diagnostic>> {
        let program = match checked(&source, &self.options.library, &self.streams) {
            Ok(program) => program,
            Err(unchecked) if unchecked.only_unseen() && !self.pipeline.is_running() => {
                self.pipeline = pipeline(&unchecked.program, &self.options, self.whence)?;
                self.held = unchecked.diagnostics;
                self.source = source;
                self.revision += 1;
                return Ok(());
            }
            Err(unchecked) if self.pipeline.is_running() => return Err(unchecked.diagnostics),
            Err(unchecked) => return Err(unchecked.beyond_unseen()),
        };
        let fresh = pipeline(&program, &self.options, self.whence)?;
        let old = std::mem::replace(&mut self.pipeline, fresh);
        if self.held.is_empty() {
            // What the two texts have in common carries on where it was.
            if let Err(refused) = self.pipeline.adopt(old) {
                self.pipeline = refused.old;
                return Err(refused.why);
            }
        } else {
            // A text that was held ran nothing to carry on.
            let problems = self.acquaint();
            if !problems.is_empty() {
                self.pipeline = old;
                return Err(problems);
            }
        }
        self.held.clear();
        self.source = source;
        self.revision += 1;
        Ok(())
    }

    /// Tells the pipeline of every stream seen so far, so that it starts on
    /// the next batch of any of them. Returns what does not fit.
    fn acquaint(&mut self) -> Vec<Diagnostic> {
        let mut problems = Vec::new();
        for (key, metadata) in &self.noted {
            problems.extend(
                self.pipeline
                    .describe(*key, metadata)
                    .into_iter()
                    .map(|(_, problem)| problem),
            );
        }
        problems
    }

    /// Checks the text again, now that more is known of the streams.
    fn recheck(&mut self) -> Result<(), RunError> {
        match checked(&self.source, &self.options.library, &self.streams) {
            // What was learned changes nothing the running text reads.
            Ok(program) if self.held.is_empty() && program == *self.program() => Ok(()),
            Ok(program) => {
                let fresh =
                    pipeline(&program, &self.options, self.whence).map_err(RunError::Spec)?;
                let old = std::mem::replace(&mut self.pipeline, fresh);
                if self.held.is_empty() {
                    // A text that was running keeps what a stream's change
                    // did not reach.
                    if let Err(refused) = self.pipeline.adopt(old) {
                        self.pipeline = refused.old;
                        return Err(RunError::Spec(refused.why));
                    }
                    self.revision += 1;
                    return Ok(());
                }
                self.held.clear();
                self.revision += 1;
                let problems = self.acquaint();
                if problems.is_empty() {
                    Ok(())
                } else {
                    Err(RunError::Spec(problems))
                }
            }
            Err(unchecked) => {
                if self.held.is_empty() {
                    // A stream the running text reads is no longer what the
                    // text needs. Nothing can run until one of them changes.
                    if let Ok(stopped) = pipeline(&unchecked.program, &self.options, self.whence) {
                        self.pipeline = stopped;
                    }
                    self.revision += 1;
                }
                let errors = |diagnostics: &[Diagnostic]| -> Vec<Diagnostic> {
                    diagnostics
                        .iter()
                        .filter(|diagnostic| {
                            diagnostic.severity == Severity::Error
                                && diagnostic.code != Some(code::NO_STREAM)
                        })
                        .cloned()
                        .collect()
                };
                let wrong = errors(&unchecked.diagnostics);
                let said = errors(&self.held);
                self.held = unchecked.diagnostics;
                // Still waiting for a stream is nothing to report. Anything
                // else is, once.
                if wrong.is_empty() || wrong == said {
                    Ok(())
                } else {
                    Err(RunError::Spec(wrong))
                }
            }
        }
    }

    /// Sets a param by rewriting its literal in the spec.
    pub fn set_param(&mut self, name: &str, value: f64) -> Result<(), SetError> {
        let param = self
            .params()
            .iter()
            .find(|param| param.name == name)
            .ok_or_else(|| SetError::Unknown(name.to_owned()))?;
        let name = name.to_owned();
        if !value.is_finite() {
            return Err(SetError::NotANumber { name, value });
        }
        if let Some((low, high)) = param
            .range
            .filter(|(low, high)| !(*low..=*high).contains(&value))
        {
            return Err(SetError::OutOfRange {
                name,
                value,
                low,
                high,
            });
        }
        if param.value == value {
            return Ok(());
        }
        let mut source = self.source.clone();
        source.replace_range(
            param.value_span.start..param.value_span.end,
            &value.to_string(),
        );
        self.replace(source)
            .map_err(|diagnostics| SetError::Rejected {
                name,
                value,
                reason: diagnostics
                    .first()
                    .map_or_else(String::new, |d| d.message.clone()),
            })
    }

    /// Takes a batch as it arrives. One that shows a stream for the first
    /// time, or shows it changed, has the text checked again if the text is
    /// held or reads that stream.
    pub fn offer(&mut self, batch: &SampleBatch) -> Result<(), RunError> {
        let key = batch.stream_key();
        let metadata = batch.metadata();
        let known = self.noted.iter().position(|(noted, _)| *noted == key);
        if known.is_none_or(|at| self.noted[at].1.rate_hz() != metadata.rate_hz()) {
            match known {
                Some(at) => self.noted[at].1 = metadata.clone(),
                None => self.noted.push((key, metadata.clone())),
            }
            let stream = stream_of(key, metadata);
            let read = self.program().sources.iter().any(|source| {
                source.path.route == stream.route && source.path.stream == stream.name
            });
            if self.streams.note(stream) && (read || !self.held.is_empty()) {
                self.recheck()?;
            }
        }
        if !self.held.is_empty() {
            return Ok(());
        }
        self.pipeline.offer(batch)
    }

    /// Runs ticks until no sample is waiting.
    pub fn deliver(&mut self) -> Result<(), RunError> {
        self.pipeline.deliver()
    }

    /// Takes what the outputs have emitted since the last call.
    pub fn drain(&mut self) -> Vec<Emitted> {
        self.pipeline.drain()
    }

    /// Whether the graph is built and taking samples.
    pub fn is_running(&self) -> bool {
        self.pipeline.is_running()
    }

    /// How many times this text's graph has been built. With the revision,
    /// it says whether the outputs are still the ones last described.
    pub fn build(&self) -> u64 {
        self.pipeline.builds()
    }

    /// Starts the running text over from nothing, as after a fault.
    pub fn restart(&mut self) {
        if !self.held.is_empty() {
            return;
        }
        if let Ok(pipeline) = pipeline(self.program(), &self.options, self.whence) {
            self.pipeline = pipeline;
            self.revision += 1;
        }
    }

    /// Each output of the running graph, or none while it is not built.
    pub fn outputs(&self) -> Vec<OutputInfo> {
        self.pipeline.outputs()
    }

    /// The streams the spec reads that have not been seen, each as the spec
    /// names it or by its path.
    pub fn waiting_for(&self) -> Vec<String> {
        let mut paths: Vec<String> = self
            .held
            .iter()
            .filter(|diagnostic| diagnostic.code == Some(code::NO_STREAM))
            .map(|diagnostic| diagnostic.span.text(&self.source).to_owned())
            .collect();
        if self.held.is_empty() {
            paths.extend(
                self.pipeline
                    .unbound()
                    .iter()
                    .map(|source| source.path.stream_path()),
            );
        }
        paths.dedup();
        paths
    }

    /// Whether the text is held, and not running, for want of a stream it
    /// names or because it does not check against the streams there are.
    pub fn is_held(&self) -> bool {
        !self.held.is_empty()
    }

    /// The streams seen so far.
    pub fn streams(&self) -> &Streams {
        &self.streams
    }
}

/// A text that did not check, with as much of its program as there is.
struct Unchecked {
    program: Program,
    diagnostics: Vec<Diagnostic>,
}

impl Unchecked {
    /// What there is to say of the text besides that it names streams not
    /// seen yet.
    fn beyond_unseen(&self) -> Vec<Diagnostic> {
        self.diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.code != Some(code::NO_STREAM))
            .cloned()
            .collect()
    }

    /// Whether all that is wrong is that streams it names have not been
    /// seen. Such a text may yet check.
    fn only_unseen(&self) -> bool {
        !self
            .beyond_unseen()
            .iter()
            .any(|diagnostic| diagnostic.severity == Severity::Error)
    }
}

fn checked(source: &str, library: &Library, streams: &Streams) -> Result<Program, Box<Unchecked>> {
    let analysis = lang::analyze_in(source, library, Some(streams));
    if analysis.has_errors() {
        return Err(Box::new(Unchecked {
            program: analysis.program,
            diagnostics: analysis.diagnostics,
        }));
    }
    // A session runs live: samples keep arriving, and no run is ever
    // whole. What needs a whole run would hold every sample and never
    // answer, so it is refused here, where that can be said.
    let waiting: Vec<Diagnostic> = whole_run_calls(&analysis.program)
        .into_iter()
        .map(|node| {
            let node = &analysis.program.nodes[node];
            let (what, instead) = match &node.op {
                Op::Call {
                    function: "detrend",
                    ..
                } => (
                    "`detrend`".to_owned(),
                    "to take a drift out as it arrives, use `highpass`",
                ),
                Op::Call {
                    function: "psd", ..
                } => (
                    "`psd`".to_owned(),
                    "the app draws the spectrum of any stream: plot the signal itself",
                ),
                Op::Call { function, .. } => (
                    format!("`{function}` with `phase = zero`"),
                    "here, use the filter without it, running forwards only",
                ),
                _ => ("this".to_owned(), "take it out of the spec"),
            };
            Diagnostic::error(
                code::WHOLE_RUN,
                node.span,
                format!("{what} needs a whole run, and a live graph never has one"),
            )
            .label("cannot run live")
            .note(format!(
                "it works over a recording: `{} run --log`",
                library.command()
            ))
            .help(instead)
        })
        .collect();
    if waiting.is_empty() {
        Ok(analysis.program)
    } else {
        Err(Box::new(Unchecked {
            program: analysis.program,
            diagnostics: waiting,
        }))
    }
}

fn pipeline(
    program: &Program,
    options: &RunOptions,
    whence: &'static str,
) -> Result<Pipeline, Vec<Diagnostic>> {
    // The options were taken when the session was opened and name no params,
    // so this cannot fail on them.
    Pipeline::new(program, options, whence).map_err(|_| Vec::new())
}
