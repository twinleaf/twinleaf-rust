//! What an editor needs to know about a spec's text. That is how to colour
//! it, what is wrong with it, the graph it describes, and where in the text
//! each part of that graph is written.
//!
//! The editor never writes a spec out from the graph. Every gesture on the
//! canvas is a splice of the text between offsets this module hands out.
//! Dragging a param replaces its digits, removing a stage deletes its text,
//! and adding one inserts ` | stage(…)`. The text is then read again, and
//! the graph is whatever it says.
//!
//! Offsets here count UTF-16 code units, as a text view does, and not the
//! bytes the rest of the language counts.

use super::builtins::{self, ArgKind, Builtin, Rule, Signals, BUILTINS};
use super::check::{format_rate, Op, Program};
use super::diag::{self, Diagnostic, NoteKind, Severity};
use super::dot::{arguments, scalar};
use super::lexer::split_number;
use super::streams::{Stream, Streams};
use super::syntax::{SyntaxElement, SyntaxKind, SyntaxNode};
use super::{analyze_in, ast, Span};
use crate::library::Library;
use crate::lower::{RUNNABLE, WHOLE_RUN};

/// A stretch of the text, in UTF-16 code units.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Range {
    pub start: usize,
    pub end: usize,
}

/// A spec as an editor sees it.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Outline {
    /// Whether the text checks. A text that does not still has an outline,
    /// of as much as could be read.
    pub ok: bool,
    /// How to colour the text. In order, and none overlap.
    pub marks: Vec<Mark>,
    pub problems: Vec<Problem>,
    /// The graph, each node after the nodes that feed it.
    pub nodes: Vec<Shape>,
    pub params: Vec<Knob>,
    /// The streams there are to read, each with the text that makes it a
    /// source. Empty where there is no device to ask.
    pub streams: Vec<Readable>,
    /// Every function the text may call.
    pub functions: Vec<Callable>,
}

/// A stretch of text and what kind of thing is written there.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Mark {
    pub range: Range,
    /// One of `keyword`, `definition`, `name`, `param`, `function`,
    /// `argument`, `channel`, `number`, `unit`, `path`, `attribute`,
    /// `operator`, `punctuation`, `comment` and `invalid`.
    pub class: &'static str,
}

/// Something wrong with the text.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Problem {
    /// `error`, `warning` or `note`.
    pub severity: &'static str,
    pub code: Option<&'static str>,
    pub message: String,
    /// What to say at the place itself. May be empty.
    pub label: String,
    pub range: Range,
    /// Counted from 1.
    pub line: usize,
    pub column: usize,
    /// Other places that bear on it, such as each arm's rate.
    pub related: Vec<Related>,
    pub notes: Vec<Note>,
    /// The whole of it as a terminal shows it.
    pub rendered: String,
}

#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Related {
    pub range: Range,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Note {
    /// `note` or `help`.
    pub kind: &'static str,
    pub text: String,
}

/// One node of the graph, which is a source, an operation, or an output.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Shape {
    pub id: String,
    /// `source`, `function`, `operator`, `select` or `output`.
    pub kind: &'static str,
    /// What it is, such as `notch`, `/0/field`, `−`, `.a` or `/255/gradient`.
    pub title: String,
    /// What it is given, such as `line, q = 30`. May be empty.
    pub detail: String,
    /// The name the spec gives it, if it has one.
    pub name: Option<String>,
    /// The nodes that feed it, in order.
    pub inputs: Vec<String>,
    /// Its signal in words, such as `500 Hz · 6 ch · nT`.
    pub signal: String,
    pub rate: f64,
    pub channels: Vec<String>,
    /// Whether there is signal processing behind it yet.
    pub runs: bool,
    /// All of the text that makes it, inputs included.
    pub range: Range,
    /// The text that is this node and no other, such as the call at the end
    /// of a pipeline, or the sign between two operands.
    pub focus: Range,
    /// The text to delete to take a stage out of its pipeline. Only a
    /// piped stage has one.
    pub remove: Option<Range>,
    /// Where a stage may be piped on after this node.
    pub append: Option<usize>,
    /// The stages that may be piped on there, each as it would be written
    /// for a signal at this rate.
    pub stages: Vec<Stage>,
    /// Where an output that starts from this node goes. Only a source has
    /// one, since nothing is piped onto a source where it is defined.
    pub start: Option<usize>,
    /// The outputs that may be started there. Each is a whole definition,
    /// which pipes one stage onto the source, with its line breaks.
    pub starts: Vec<Stage>,
}

/// A stage to pipe on, written out.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Stage {
    pub function: &'static str,
    /// What to insert, the pipe included, such as ` | lowpass(50 Hz)`.
    pub text: String,
}

/// A stream there is to read, with the definitions that make it a source.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Readable {
    /// How a source names it. That is its name, or its path where several
    /// sensors have a stream of that name.
    pub stream: String,
    /// Where its sensor is in the tree, such as `/0`.
    pub route: String,
    /// It in words, such as `500 Hz · 2 ch · V`.
    pub signal: String,
    /// The definition that reads every column of it.
    pub all: Insert,
    /// Its columns, in its own order.
    pub columns: Vec<ReadableColumn>,
}

/// One column of a stream, with the definition that reads it alone.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct ReadableColumn {
    pub name: String,
    /// Empty where the sensor gives none.
    pub unit: String,
    pub one: Insert,
}

/// Text to put into the spec, which defines something on a line of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Insert {
    /// Where it goes.
    pub at: usize,
    /// What goes there, with the line breaks that set it apart.
    pub text: String,
    /// The name it defines, where that stands once the text is in. This
    /// is what to select, so that it can be typed over.
    pub name: Range,
}

/// A function the text may call.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Callable {
    pub name: &'static str,
    /// How a call is written, defaults included.
    pub usage: &'static str,
    /// What it gives, in a few words. Empty where nothing says.
    pub gives: &'static str,
    /// Whether it is piped onto one signal. The rest join several signals,
    /// and are written by hand.
    pub piped: bool,
    /// Whether a graph that is running can run it. Some need a whole
    /// recording, and some have no signal processing behind them yet.
    pub live: bool,
}

/// A param, and where its value is written.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Knob {
    pub name: String,
    /// Empty for a param without one.
    pub unit: String,
    pub value: f64,
    pub low: Option<f64>,
    pub high: Option<f64>,
    /// The whole definition.
    pub range: Range,
    /// The digits of the value, and its sign. This is what to replace to
    /// set it.
    pub digits: Range,
}

/// Reads `source` and says what an editor needs to know about it. No device
/// is there to ask, so each source states its own rate and channels.
pub fn outline(source: &str) -> Outline {
    outline_in(source, None)
}

/// Reads `source` against the streams there are to read, and says what an
/// editor needs to know about it. A source takes from its stream whatever
/// it does not state, so that `source a = field` is enough.
pub fn outline_in(source: &str, streams: Option<&Streams>) -> Outline {
    // The text may be bound for a graph with functions of its own. One
    // that is not known here is drawn as passing its input on and remarked
    // on, and the graph that runs the text has the last word.
    let analysis = analyze_in(source, &Library::standard().trusting(), streams);
    let offsets = Offsets::new(source);
    let params: Vec<&str> = analysis
        .program
        .params
        .iter()
        .map(|param| param.name.as_str())
        .collect();
    let mut marks = Vec::new();
    mark(&analysis.syntax, source, &params, &mut marks);
    Outline {
        ok: !analysis.has_errors(),
        marks: joined(marks)
            .into_iter()
            .map(|(span, class)| Mark {
                range: offsets.range(span),
                class,
            })
            .collect(),
        problems: analysis
            .diagnostics
            .iter()
            .map(|diagnostic| problem(diagnostic, source, &offsets))
            .collect(),
        nodes: shapes(&analysis.program, &analysis.syntax, source, &offsets),
        streams: streams.map_or_else(Vec::new, |streams| {
            readables(streams, &analysis.syntax, source, &offsets)
        }),
        functions: BUILTINS
            .iter()
            .map(|builtin| Callable {
                name: builtin.name,
                usage: builtin.usage,
                gives: builtins::summary(builtin.name),
                piped: builtin.signals == Signals::One && builtin.named_signal.is_none(),
                live: RUNNABLE.contains(&builtin.name) && !WHOLE_RUN.contains(&builtin.name),
            })
            .collect(),
        params: analysis
            .program
            .params
            .iter()
            .map(|param| Knob {
                name: param.name.clone(),
                // A param without a unit has nothing to show for one.
                unit: match param.unit.is_none() {
                    true => String::new(),
                    false => param.unit.to_string(),
                },
                value: param.value,
                low: param.range.map(|(low, _)| low),
                high: param.range.map(|(_, high)| high),
                range: offsets.range(param.span),
                digits: offsets.range(param.value_span),
            })
            .collect(),
    }
}

/// Byte offsets to UTF-16 offsets.
struct Offsets(Vec<usize>);

impl Offsets {
    fn new(source: &str) -> Self {
        let mut units = Vec::with_capacity(source.len() + 1);
        let mut count = 0;
        for character in source.chars() {
            units.extend(std::iter::repeat_n(count, character.len_utf8()));
            count += character.len_utf16();
        }
        units.push(count);
        Self(units)
    }

    fn at(&self, offset: usize) -> usize {
        self.0[offset.min(self.0.len() - 1)]
    }

    fn range(&self, span: Span) -> Range {
        Range {
            start: self.at(span.start),
            end: self.at(span.end.max(span.start)),
        }
    }
}

/// Runs together the marks that touch and are of one class, so that a path
/// or `@rate` is one stretch.
fn joined(marks: Vec<(Span, &'static str)>) -> Vec<(Span, &'static str)> {
    let mut out: Vec<(Span, &'static str)> = Vec::with_capacity(marks.len());
    for (span, class) in marks {
        if span.start == span.end {
            continue;
        }
        match out.last_mut() {
            Some((last, same)) if *same == class && last.end == span.start => last.end = span.end,
            _ => out.push((span, class)),
        }
    }
    out
}

/// Classes every token under `node` that is worth a colour.
fn mark(node: &SyntaxNode, source: &str, params: &[&str], out: &mut Vec<(Span, &'static str)>) {
    use SyntaxKind::*;
    // Everything in a path or a unit is the path or the unit.
    let whole = match node.kind {
        Path | StreamName => Some("path"),
        Unit => Some("unit"),
        _ => None,
    };
    for child in &node.children {
        let token = match child {
            SyntaxElement::Node(child) => {
                mark(child, source, params, out);
                continue;
            }
            SyntaxElement::Token(token) => token,
        };
        let class = match token.kind {
            Whitespace | Eof => continue,
            Comment => "comment",
            Unknown => "invalid",
            _ if whole.is_some() => whole.unwrap_or_default(),
            SourceKw | ParamKw | LetKw | OutKw | FnKw | InKw => "keyword",
            Number => {
                // `10s` is a number and then a unit.
                let text = token.span.text(source);
                let suffix = split_number(text).1.map_or(0, str::len);
                let split = token.span.end - suffix;
                out.push((Span::new(token.span.start, split), "number"));
                out.push((Span::new(split, token.span.end), "unit"));
                continue;
            }
            Ident => match node.kind {
                SourceItem | ParamItem | LetItem | OutItem | FnItem => "definition",
                Attr => "attribute",
                Call => "function",
                Arg => "argument",
                Select => "channel",
                // `10 s`: the unit of a quantity.
                Literal => "unit",
                NameRef if params.contains(&token.span.text(source)) => "param",
                _ => "name",
            },
            At => "attribute",
            Dot if node.kind == Select => "channel",
            Eq | Pipe | DotDot | Plus | Minus | Star | Slash | Caret => "operator",
            Dot | Comma | Colon | LParen | RParen | LBracket | RBracket => "punctuation",
            // The rest are kinds of node, which no token has.
            _ => continue,
        };
        out.push((token.span, class));
    }
}

fn problem(diagnostic: &Diagnostic, source: &str, offsets: &Offsets) -> Problem {
    let before = &source[..diagnostic.span.start.min(source.len())];
    let line_start = before.rfind('\n').map_or(0, |at| at + 1);
    Problem {
        severity: match diagnostic.severity {
            Severity::Error => "error",
            Severity::Warning => "warning",
            Severity::Note => "note",
        },
        code: diagnostic.code,
        message: diagnostic.message.clone(),
        label: diagnostic.label.clone(),
        range: offsets.range(diagnostic.span),
        line: before.matches('\n').count() + 1,
        column: before[line_start..].chars().count() + 1,
        related: diagnostic
            .labels
            .iter()
            .map(|(span, label)| Related {
                range: offsets.range(*span),
                label: label.clone(),
            })
            .collect(),
        notes: diagnostic
            .notes
            .iter()
            .map(|(kind, text)| Note {
                kind: match kind {
                    NoteKind::Note => "note",
                    NoteKind::Help => "help",
                },
                text: text.clone(),
            })
            .collect(),
        rendered: diag::render(diagnostic, "dsp.spec", source),
    }
}

/// The syntax nodes from the root down to the innermost one that is
/// exactly `span`, or as far as the tree goes towards it.
fn path_to(root: &SyntaxNode, span: Span) -> Vec<&SyntaxNode> {
    let mut path = vec![root];
    let mut at = root;
    while let Some(child) = at
        .nodes()
        .find(|child| child.span.start <= span.start && span.end <= child.span.end)
    {
        path.push(child);
        at = child;
    }
    path
}

/// Where in the text a node of the program is written.
struct Written {
    focus: Span,
    remove: Option<Span>,
    append: Option<usize>,
}

fn written(root: &SyntaxNode, span: Span) -> Written {
    use SyntaxKind::*;
    let path = path_to(root, span);
    let exact: Vec<usize> = (0..path.len())
        .filter(|&index| path[index].span == span)
        .collect();
    let (Some(&outer), Some(&inner)) = (exact.first(), exact.last()) else {
        return Written {
            focus: span,
            remove: None,
            append: None,
        };
    };
    let node = path[inner];
    let operator = |kinds: &[SyntaxKind]| {
        node.tokens()
            .find(|token| kinds.contains(&token.kind))
            .map(|token| token.span)
    };
    let focus = match node.kind {
        Pipeline => node.node(Call).map(|call| call.span),
        Binary => operator(&[Plus, Minus, Star, Slash]),
        Conversion => operator(&[InKw]).map(|keyword| Span::new(keyword.start, span.end)),
        _ => None,
    }
    .unwrap_or(span);
    // Taking a stage out leaves what was piped into it.
    let remove = match node.kind {
        Pipeline => node
            .nodes()
            .next()
            .map(|input| Span::new(input.span.end, span.end)),
        _ => None,
    };
    // A stage can follow only where a pipe would end the expression: a
    // definition's whole value, what is already piped onwards, or
    // anything in parentheses or passed as an argument. After an operand
    // it would need parentheses of its own, and a conversion comes last.
    // An argument written without a name is a node around its expression
    // and no wider than it.
    let parent = outer.checked_sub(1).map(|index| path[index]);
    let first = |parent: &SyntaxNode| parent.nodes().next().is_some_and(|n| n.span == span);
    let fits = path[outer].kind == Arg
        || parent.is_some_and(|parent| match parent.kind {
            LetItem | OutItem | FnItem | Paren | Arg => true,
            Pipeline | Conversion => first(parent),
            _ => false,
        });
    Written {
        focus,
        remove,
        append: (fits && node.kind != Conversion).then_some(span.end),
    }
}

fn shapes(program: &Program, root: &SyntaxNode, source: &str, offsets: &Offsets) -> Vec<Shape> {
    // The names `let` gives to nodes: the node written as the whole of
    // each value, parentheses aside.
    let mut names: Vec<Option<String>> = vec![None; program.nodes.len()];
    let file = ast::lower(root, source);
    for item in &file.items {
        let ast::Item::Let(binding) = item else {
            continue;
        };
        let mut value = &binding.value;
        while let ast::Expr::Paren { inner, .. } = value {
            value = inner;
        }
        let span = value.span();
        let made = program.nodes.iter().rposition(|node| node.span == span);
        if let (Some(node), Some(name)) = (made, &binding.name) {
            names[node] = Some(name.text.clone());
        }
    }

    let signal = |node: usize| program.signal_of(node);
    let channels = |node: usize| -> Vec<String> {
        let channels = &program.nodes[node].ty.channels;
        channels.iter().map(|c| c.name.clone()).collect()
    };
    let one_unit = |node: usize| -> bool {
        let channels = &program.nodes[node].ty.channels;
        let first = channels.get(0).map(|channel| &channel.unit);
        channels.iter().all(|channel| Some(&channel.unit) == first)
    };

    // An output started from a source goes at the end of the text, a line
    // clear of what is there.
    let taken = taken_names(&file);
    let gap = match source {
        text if text.is_empty() || text.ends_with("\n\n") => "",
        text if text.ends_with('\n') => "\n",
        _ => "\n\n",
    };

    let mut shapes = Vec::with_capacity(program.nodes.len() + program.outputs.len());
    for (index, node) in program.nodes.iter().enumerate() {
        let rate = program.rate_of(index);
        let (kind, title, detail, runs) = match &node.op {
            Op::Source { source } => (
                "source",
                program.sources[*source].path.to_string(),
                String::new(),
                true,
            ),
            Op::Select { name } => ("select", format!(".{name}"), String::new(), true),
            Op::Call { function, args, .. } => (
                "function",
                (*function).to_owned(),
                arguments(args).join(", "),
                // One taken on trust is taken to run.
                program.library.find(function).is_none() || program.library.runs(function),
            ),
            Op::Add => ("operator", "+".to_owned(), String::new(), true),
            Op::Subtract => ("operator", "−".to_owned(), String::new(), true),
            Op::Scale { factor, divide } => (
                "operator",
                if *divide { "÷" } else { "×" }.to_owned(),
                scalar(program, &factor.expr),
                true,
            ),
            Op::Negate => ("operator", "−".to_owned(), String::new(), true),
            Op::Declare { unit } => ("operator", format!("in {unit}"), String::new(), true),
        };
        let place = match &node.op {
            // A source is its whole definition, and nothing is piped onto
            // a definition: it is used by name.
            Op::Source { .. } => Written {
                focus: node.span,
                remove: None,
                append: None,
            },
            _ => written(root, node.span),
        };
        let name = match &node.op {
            Op::Source { source } => Some(program.sources[*source].name.clone()),
            _ => names[index].take(),
        };
        // Each named for what it is, as `field_lowpass`, since the name is
        // what its stream is called.
        let starts: Vec<Stage> = match (&node.op, &name) {
            (Op::Source { .. }, Some(from)) => stages(rate, one_unit(index))
                .into_iter()
                .map(|stage| {
                    let made = free_name(&format!("{from}_{}", stage.function), &taken);
                    Stage {
                        function: stage.function,
                        text: format!("{gap}out {made} = {from}{}\n", stage.text),
                    }
                })
                .collect(),
            _ => Vec::new(),
        };
        shapes.push(Shape {
            id: format!("n{index}"),
            kind,
            title,
            detail,
            name,
            inputs: node
                .inputs
                .iter()
                .map(|input| format!("n{input}"))
                .collect(),
            signal: signal(index),
            rate,
            channels: channels(index),
            runs,
            range: offsets.range(node.span),
            focus: offsets.range(place.focus),
            remove: place.remove.map(|span| offsets.range(span)),
            append: place.append.map(|offset| offsets.at(offset)),
            stages: match place.append {
                Some(_) => stages(rate, one_unit(index)),
                None => Vec::new(),
            },
            start: (!starts.is_empty()).then(|| offsets.at(source.len())),
            starts,
        });
    }
    for (index, output) in program.outputs.iter().enumerate() {
        // A stage piped onto an output goes at the end of its value, even
        // when that is no more than a name. A conversion comes last, so
        // nothing follows one.
        let value = file.items.iter().find_map(|item| match item {
            ast::Item::Out(out) if out.span == output.span => Some(&out.value),
            _ => None,
        });
        let append = value
            .filter(|value| !matches!(value, ast::Expr::In { .. } | ast::Expr::Missing(_)))
            .map(|value| value.span().end);
        let rate = program.rate_of(output.node);
        shapes.push(Shape {
            id: format!("out{index}"),
            kind: "output",
            title: format!("/255/{}", output.name),
            detail: String::new(),
            name: Some(output.name.clone()),
            inputs: vec![format!("n{}", output.node)],
            signal: signal(output.node),
            rate,
            channels: channels(output.node),
            runs: true,
            range: offsets.range(output.span),
            focus: offsets.range(output.span),
            remove: None,
            append: append.map(|offset| offsets.at(offset)),
            stages: match append {
                Some(_) => stages(rate, one_unit(output.node)),
                None => Vec::new(),
            },
            start: None,
            starts: Vec::new(),
        });
    }
    shapes
}

/// The streams there are to read, each with the definitions that would make
/// it a source of this text.
fn readables(
    streams: &Streams,
    root: &SyntaxNode,
    source: &str,
    offsets: &Offsets,
) -> Vec<Readable> {
    let file = ast::lower(root, source);
    // A new source goes under the last one there is, on a line of its own.
    // Where there is none it goes ahead of the first definition, and in a
    // text with no definitions at its end.
    let last_source = file
        .items
        .iter()
        .filter(|item| matches!(item, ast::Item::Source(_)))
        .map(|item| item.span().end)
        .next_back();
    let (at, before, after) = match (last_source, file.items.first()) {
        (Some(end), _) => {
            // After whatever else is on its line, such as a comment.
            let line_end = source[end..].find('\n').map_or(source.len(), |at| end + at);
            (line_end, "\n", "")
        }
        (None, Some(first)) => (first.span().start, "", "\n\n"),
        (None, None) => {
            let fresh = source.is_empty() || source.ends_with('\n');
            (source.len(), if fresh { "" } else { "\n" }, "\n")
        }
    };
    let taken = taken_names(&file);
    let insert = |wanted: &str, reference: &str| {
        let name = free_name(wanted, &taken);
        let lead = format!("{before}source ");
        let start = offsets.at(at) + lead.encode_utf16().count();
        Insert {
            at: offsets.at(at),
            text: format!("{lead}{name} = {reference}{after}"),
            name: Range {
                start,
                end: start + name.encode_utf16().count(),
            },
        }
    };

    streams
        .iter()
        .filter_map(|stream| {
            // By its name where that says which stream, and by its path
            // where it does not, or where the name cannot be written bare.
            let bare = streams.named(&stream.name).len() == 1 && is_name(&stream.name);
            let path = stream.path();
            if !bare && !fits_a_path(&stream.name) {
                return None;
            }
            let named = if bare { &stream.name } else { &path };
            let columns: Vec<ReadableColumn> = stream
                .columns
                .iter()
                .filter_map(|column| {
                    let dotted = bare && column.name.split('.').all(is_name);
                    let reference = if dotted {
                        format!("{named}.{}", column.name)
                    } else if fits_a_path(&stream.name) && fits_a_path(&column.name) {
                        format!("{path}/{}", column.name)
                    } else {
                        return None;
                    };
                    // Called for the last part of its name, as `x` of
                    // `sync.vco.x`.
                    let wanted = column.name.rsplit('.').next().unwrap_or(&column.name);
                    Some(ReadableColumn {
                        name: column.name.clone(),
                        unit: column.unit.clone(),
                        one: insert(wanted, &reference),
                    })
                })
                .collect();
            Some(Readable {
                stream: named.clone(),
                route: route_of(stream),
                signal: in_words(stream),
                all: insert(&stream.name, named),
                columns,
            })
        })
        .collect()
}

/// The names a new definition may not take, which are those the text
/// defines, those of the functions, and the words the language keeps.
fn taken_names(file: &ast::File) -> Vec<&str> {
    file.items
        .iter()
        .filter_map(|item| item.name().map(|name| name.text.as_str()))
        .chain(BUILTINS.iter().map(|builtin| builtin.name))
        .chain(KEYWORDS.iter().copied())
        .collect()
}

/// The words a name cannot be, because each begins or joins something.
const KEYWORDS: [&str; 6] = ["source", "param", "let", "out", "fn", "in"];

/// Whether `text` can be written as a name.
fn is_name(text: &str) -> bool {
    let mut characters = text.chars();
    characters
        .next()
        .is_some_and(|first| first.is_alphabetic() || first == '_')
        && characters.all(|c| c.is_alphanumeric() || c == '_')
        && !KEYWORDS.contains(&text)
}

/// Whether `text` can be written as one part of a stream path.
fn fits_a_path(text: &str) -> bool {
    !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '-'))
        && !text.split(['.', '-']).any(|part| part == "in")
}

/// A name like `wanted` that nothing in `taken` has. What cannot be in a
/// name is written `_`, and a number is counted up from 2 until it is free.
fn free_name(wanted: &str, taken: &[&str]) -> String {
    let mut base: String = wanted
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if !base
        .chars()
        .next()
        .is_some_and(|first| first.is_alphabetic() || first == '_')
    {
        base.insert(0, '_');
    }
    let mut name = base.clone();
    let mut count = 2;
    while taken.contains(&name.as_str()) {
        name = format!("{base}{count}");
        count += 1;
    }
    name
}

/// Where a stream's sensor is in the tree, such as `/0`, or `/` at the root.
fn route_of(stream: &Stream) -> String {
    if stream.route.is_empty() {
        return "/".to_owned();
    }
    stream.route.iter().map(|hop| format!("/{hop}")).collect()
}

/// A stream in words, such as `500 Hz · 2 ch · V`. The unit is left out
/// where its columns do not share one.
fn in_words(stream: &Stream) -> String {
    let mut text = format!("{} · {} ch", format_rate(stream.rate), stream.columns.len());
    if let Some(first) = stream
        .columns
        .first()
        .filter(|first| !first.unit.is_empty())
    {
        if stream
            .columns
            .iter()
            .all(|column| column.unit == first.unit)
        {
            text.push_str(&format!(" · {}", first.unit));
        }
    }
    text
}

/// The stages that can be piped onto a signal at `rate`, each written with
/// arguments that suit it. `one_unit` is whether the signal's channels share
/// a unit, which is what a length of them needs.
fn stages(rate: f64, one_unit: bool) -> Vec<Stage> {
    BUILTINS
        .iter()
        .filter(|builtin| {
            builtin.signals == Signals::One
                && builtin.named_signal.is_none()
                && RUNNABLE.contains(&builtin.name)
                // An editor edits a graph that is running, which cannot
                // run what needs a whole recording.
                && !WHOLE_RUN.contains(&builtin.name)
                && (one_unit || builtin.rule != Rule::Magnitude)
        })
        .map(|builtin| Stage {
            function: builtin.name,
            text: format!(" | {}", written_for(builtin, rate)),
        })
        .collect()
}

/// A call of `builtin` with every argument it requires, for a signal at
/// `rate`.
fn written_for(builtin: &Builtin, rate: f64) -> String {
    let args: Vec<String> = builtin
        .args
        .iter()
        .filter(|arg| arg.required)
        .map(|arg| match arg.kind {
            ArgKind::Frequency => {
                let hertz = match (builtin.name, arg.name) {
                    // Mains, where the signal reaches that far.
                    ("notch", _) if rate > 150.0 => 60.0,
                    (_, "lo") | ("highpass", _) => round_down(rate / 100.0),
                    _ => round_down(rate / 10.0),
                };
                format!("{hertz} Hz")
            }
            ArgKind::Rate => format!("{} Hz", round_down(rate / 2.0)),
            ArgKind::Time | ArgKind::Span => "1 s".to_owned(),
            ArgKind::Number => "1".to_owned(),
            ArgKind::Integer { min } => min.to_string(),
            ArgKind::Choice(words) => words.first().copied().unwrap_or_default().to_owned(),
        })
        .collect();
    format!("{}({})", builtin.name, args.join(", "))
}

/// The largest of 1, 2 and 5 times a power of ten that is no more than
/// `value`.
fn round_down(value: f64) -> f64 {
    let exponent = value.log10().floor();
    let decade = 10f64.powf(exponent);
    let leading = value / decade;
    let step = if leading >= 5.0 {
        5.0
    } else if leading >= 2.0 {
        2.0
    } else {
        1.0
    };
    // Written through its decimal form, so that 0.2 reads as 0.2.
    format!("{step}e{exponent}").parse().unwrap_or(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_down_to_one_two_or_five() {
        assert_eq!(round_down(100.0), 100.0);
        assert_eq!(round_down(48.0), 20.0);
        assert_eq!(round_down(5.0), 5.0);
        assert_eq!(round_down(0.25), 0.2);
        assert_eq!(round_down(999.0), 500.0);
    }

    #[test]
    fn offsets_count_utf16_code_units() {
        // `µ` is two bytes and one code unit; an emoji is four and two.
        let offsets = Offsets::new("aµ😀b");
        assert_eq!(offsets.at(0), 0);
        assert_eq!(offsets.at(1), 1);
        assert_eq!(offsets.at(3), 2);
        assert_eq!(offsets.at(7), 4);
        assert_eq!(offsets.at(8), 5);
    }
}
