//! The `plan!` and `settings!` declarations `twinleaf_device::declare` documents, each
//! expression's reads inferred from the expression itself.

use std::collections::HashMap;

use proc_macro2::{TokenStream, TokenTree};
use quote::{ToTokens, format_ident, quote};
use syn::ext::IdentExt;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{Attribute, Error, Expr, ExprClosure, ExprStruct, braced, bracketed, parenthesized};
use syn::{Ident, LitStr, Pat, Result, Stmt, Token, Type, Visibility};

/// Declares a group whose views and outputs are one plan of its requests.
#[proc_macro]
pub fn plan(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let plan = syn::parse_macro_input!(input as Plan);
    plan.expand()
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// Declares a board: a struct of groups and readouts, its groups planned in the order their shares flow.
#[proc_macro]
pub fn settings(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    syn::parse_macro_input!(input as Settings).expand().into()
}

/// The sentence the doc comment among some attributes says, empty for none.
#[doc(hidden)]
#[proc_macro]
pub fn sentence(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let attrs = syn::parse_macro_input!(input with Attribute::parse_outer);
    said(&attrs).into_token_stream().into()
}

/// The lines of the doc comment in `attrs`, joined with a space.
fn said(attrs: &[Attribute]) -> String {
    let docs = attrs.iter().filter(|attr| attr.path().is_ident("doc"));
    let texts = docs.filter_map(|attr| {
        let value = &attr.meta.require_name_value().ok()?.value;
        syn::parse2::<LitStr>(value.to_token_stream()).ok()
    });
    let lines: Vec<String> = texts.map(|text| text.value()).collect();
    let lines = lines.iter().flat_map(|text| text.lines().map(str::trim));
    lines
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// What `f` makes of each of `items`.
fn each<'a, T, U>(items: &'a [T], f: impl Fn(&'a T) -> U) -> Vec<U> {
    items.iter().map(f).collect()
}

/// The tokens up to the next `;`, which it takes.
fn until(input: ParseStream) -> Result<TokenStream> {
    let mut tokens = TokenStream::new();
    while !input.peek(Token![;]) {
        tokens.extend([input.parse::<TokenTree>()?]);
    }
    input.parse::<Token![;]>().map(|_| tokens)
}

/// What follows the `=` next.
fn assigned<T: Parse>(input: ParseStream) -> Result<T> {
    input.parse::<Token![=]>().and_then(|_| input.parse())
}

/// `name: Type`.
fn typed(input: ParseStream) -> Result<(Ident, Type)> {
    Ok((
        input.parse()?,
        input.parse::<Token![:]>().and_then(|_| input.parse())?,
    ))
}

/// What follows `token` if it is next.
fn after<T: syn::token::Token + Parse, U: Parse>(input: ParseStream) -> Result<Option<U>> {
    input
        .parse::<Option<T>>()?
        .map(|_| input.parse())
        .transpose()
}

/// Takes the keyword `word` if it is next.
fn word(input: ParseStream, word: &str) -> Result<bool> {
    match input.fork().call(Ident::parse_any) {
        Ok(next) if next == word => input.call(Ident::parse_any).map(|_| true),
        Ok(_) | Err(_) => Ok(false),
    }
}

/// `, put request = value`, if it is next.
fn put<T: Parse>(input: ParseStream) -> Result<Option<(Ident, T)>> {
    match input.parse::<Option<Token![,]>>()? {
        Some(_) => word(input, "put").and_then(|_| Ok(Some((input.parse()?, assigned(input)?)))),
        None => Ok(None),
    }
}

/// What both declarations open with: the crate their code names, then the struct.
struct Head {
    root: TokenStream,
    attrs: Vec<Attribute>,
    vis: Visibility,
    name: Ident,
    args: Vec<(Ident, Type)>,
}

impl Parse for Head {
    fn parse(input: ParseStream) -> Result<Self> {
        let root = match input.parse::<Option<Token![crate]>>()? {
            Some(_) => until(input)?,
            None => quote!(::twinleaf_device),
        };
        let (attrs, vis) = (input.call(Attribute::parse_outer)?, input.parse()?);
        let name = input
            .parse::<Token![struct]>()
            .and_then(|_| input.parse())?;
        let mut args = Vec::new();
        if input.peek(syn::token::Paren) {
            let content;
            parenthesized!(content in input);
            args.extend(content.parse_terminated(typed, Token![,])?);
        }
        Ok(Self {
            root,
            attrs,
            vis,
            name,
            args,
        })
    }
}

impl Head {
    /// The struct of `fields`, `impl Default` when `new` takes nothing `more`, and `new`'s parameters.
    fn declare(&self, fields: TokenStream, more: bool) -> (TokenStream, TokenStream) {
        let (
            Head {
                attrs, vis, name, ..
            },
            (arg, ty),
        ) = (
            self,
            self.args.iter().cloned().unzip::<_, _, Vec<_>, Vec<_>>(),
        );
        let default = (self.args.is_empty() && !more).then(|| {
            quote!(impl ::core::default::Default for #name { fn default() -> Self { Self::new() } })
        });
        (
            quote!(#(#attrs)* #vis struct #name { #fields } #default),
            quote!(#(#arg: #ty),*),
        )
    }
}

/// The names an expression reads that nothing inside it binds, and a macro whose reads it cannot tell.
#[derive(Default)]
struct Reads {
    bound: Vec<Ident>,
    read: Vec<Ident>,
    hidden: Option<Error>,
}

impl Reads {
    /// What `expr` reads.
    fn of(expr: &Expr) -> Result<Vec<Ident>> {
        let mut reads = Self::default();
        reads.visit_expr(expr);
        reads.hidden.map_or(Ok(reads.read), Err)
    }

    /// Visit what `within` visits with the names `pats` bind bound.
    fn scoped<'a>(
        &mut self,
        pats: impl IntoIterator<Item = &'a Pat>,
        within: impl FnOnce(&mut Self),
    ) {
        let mark = self.bound.len();
        pats.into_iter()
            .for_each(|pat| Binds(&mut self.bound).visit_pat(pat));
        within(self);
        self.bound.truncate(mark);
    }
}

/// Collects the names a pattern binds.
struct Binds<'b>(&'b mut Vec<Ident>);

impl Visit<'_> for Binds<'_> {
    fn visit_pat_ident(&mut self, pat: &syn::PatIdent) {
        self.0.push(pat.ident.clone());
        visit::visit_pat_ident(self, pat);
    }
}

impl<'a> Visit<'a> for Reads {
    fn visit_expr_path(&mut self, path: &syn::ExprPath) {
        if let Some(name) = path.path.get_ident()
            && path.qself.is_none()
            && !self.bound.contains(name)
        {
            self.read.push(name.clone());
        }
    }

    fn visit_expr_closure(&mut self, closure: &'a ExprClosure) {
        self.scoped(&closure.inputs, |reads| reads.visit_expr(&closure.body));
    }

    fn visit_arm(&mut self, arm: &'a syn::Arm) {
        self.scoped([&arm.pat], |reads| {
            arm.guard
                .iter()
                .for_each(|(_, guard)| reads.visit_expr(guard));
            reads.visit_expr(&arm.body);
        });
    }

    fn visit_expr_if(&mut self, branch: &'a syn::ExprIf) {
        let Expr::Let(binding) = &*branch.cond else {
            return visit::visit_expr_if(self, branch);
        };
        self.visit_expr(&binding.expr);
        self.scoped([&*binding.pat], |reads| {
            reads.visit_block(&branch.then_branch)
        });
        branch
            .else_branch
            .iter()
            .for_each(|(_, other)| self.visit_expr(other));
    }

    fn visit_expr_for_loop(&mut self, each: &'a syn::ExprForLoop) {
        self.visit_expr(&each.expr);
        self.scoped([&*each.pat], |reads| reads.visit_block(&each.body));
    }

    fn visit_block(&mut self, block: &'a syn::Block) {
        self.scoped([], |reads| {
            block.stmts.iter().for_each(|stmt| match stmt {
                Stmt::Local(local) => {
                    local
                        .init
                        .iter()
                        .for_each(|init| reads.visit_local_init(init));
                    Binds(&mut reads.bound).visit_pat(&local.pat);
                }
                Stmt::Item(_) | Stmt::Expr(..) | Stmt::Macro(_) => reads.visit_stmt(stmt),
            })
        });
    }

    fn visit_macro(&mut self, mac: &'a syn::Macro) {
        match mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
            Ok(exprs) => exprs.iter().for_each(|expr| self.visit_expr(expr)),
            Err(_) => {
                self.hidden = Some(Error::new_spanned(
                    mac,
                    "a plan cannot tell what this macro reads",
                ))
            }
        }
    }
}

/// What a `caps` or `floors` bounds: a request of the group, or an entry outside it by full name.
enum Bounded {
    Request(Ident),
    Entry(LitStr),
}

/// A fact in a request's or a view's `[…]`.
enum Fact {
    Unit(LitStr),
    Step(Ident, Box<Expr>),
    Bounds(bool, Bounded),
    Confirm(Ident),
    Choice(Punctuated<LitStr, Token![,]>),
    Bits(Punctuated<LitStr, Token![,]>),
}

impl Parse for Fact {
    fn parse(input: ParseStream) -> Result<Self> {
        if input.peek(LitStr) {
            return input.parse().map(Fact::Unit);
        }
        let kind = input.call(Ident::parse_any)?;
        match kind.to_string().as_str() {
            "step" => Ok(Fact::Step(kind, input.parse()?)),
            "caps" | "floors" => {
                let bounded = match input.peek(LitStr) {
                    true => Bounded::Entry(input.parse()?),
                    false => Bounded::Request(input.parse()?),
                };
                Ok(Fact::Bounds(kind == "caps", bounded))
            }
            "confirm" => {
                let how = input.call(Ident::parse_any)?.to_string();
                Ok(Fact::Confirm(format_ident!(
                    "{}{}",
                    how[..1].to_uppercase(),
                    &how[1..]
                )))
            }
            list @ ("choice" | "bits") => {
                let names;
                parenthesized!(names in input);
                let names = names.parse_terminated(<LitStr as Parse>::parse, Token![,])?;
                Ok(match list {
                    "choice" => Fact::Choice(names),
                    _ => Fact::Bits(names),
                })
            }
            _ => Err(Error::new_spanned(
                kind,
                "a fact is a unit, step, caps, floors, confirm, choice or bits",
            )),
        }
    }
}

/// A request's or a view's `name as "rpc": ty [facts]`, its full name joined to the group's.
struct Named {
    doc: Vec<Attribute>,
    name: Ident,
    full: String,
    ty: Type,
    facts: Vec<Fact>,
}

impl Named {
    /// `name as "rpc": ty [facts]`, in the group `prefix` if it has one, under `doc`.
    fn parse(input: ParseStream, prefix: Option<&str>, doc: Vec<Attribute>) -> Result<Self> {
        let name: Ident = input.parse()?;
        let rpc = after::<Token![as], LitStr>(input)?.map_or(name.to_string(), |rpc| rpc.value());
        let ty = input.parse::<Token![:]>().and_then(|_| input.parse())?;
        let mut facts = Vec::new();
        if input.peek(syn::token::Bracket) {
            let content;
            bracketed!(content in input);
            facts.extend(content.parse_terminated(Fact::parse, Token![,])?);
        }
        Ok(Self {
            doc,
            name,
            full: prefix.map_or(rpc.clone(), |prefix| format!("{prefix}.{rpc}")),
            ty,
            facts,
        })
    }
}

/// A host's request of a plan: `= default, lo..=hi, flags`.
struct Request {
    named: Named,
    default: Expr,
    range: Option<(Expr, Expr)>,
    flags: Vec<(Ident, Option<Expr>)>,
}

impl Request {
    /// What its flag `name` holds, if it has that flag.
    fn flag(&self, name: &str) -> Option<Option<&Expr>> {
        (self.flags.iter()).find_map(|(flag, arg)| (flag == name).then_some(arg.as_ref()))
    }
}

/// What a plan signals: `output name: Type { … } => target;` or `output name: Type = expr =>
/// target;`, or a `share`, handed along the commit and signalled to its target when it names one.
struct Output {
    doc: Vec<Attribute>,
    name: Ident,
    ty: Type,
    value: Expr,
    target: Option<Expr>,
    share: bool,
}

/// A view of a plan: its name, its value and what writing it puts.
type View = (Named, Expr, Option<(Ident, ExprClosure)>);

/// A group declared with `plan!`.
struct Plan {
    head: Head,
    prefix: Option<String>,
    named: Option<Expr>,
    hold: Option<bool>,
    consts: Vec<(Ident, Option<Type>, Expr)>,
    shown: Vec<(Ident, Expr)>,
    requests: Vec<Request>,
    views: Vec<View>,
    outputs: Vec<Output>,
    nodes: Vec<(Ident, Expr)>,
    actions: Vec<(String, Option<Ident>, Vec<Attribute>)>,
    boots: Vec<(Ident, ExprClosure)>,
}

impl Parse for Plan {
    fn parse(input: ParseStream) -> Result<Self> {
        let head = input.parse()?;
        let (prefix, named) = match after::<Token![as], LitStr>(input)? {
            Some(prefix) => (Some(prefix.value()), None),
            None if word(input, "named")? => {
                let fields;
                parenthesized!(fields in input);
                (None, Some(fields.parse()?))
            }
            None => (None, None),
        };
        let hold = match input.parse::<Option<Ident>>()? {
            None => None,
            Some(policy) if prefix.is_none() => {
                return Err(Error::new_spanned(
                    policy,
                    "a plan with a policy names its group: `as \"prefix\" policy`",
                ));
            }
            Some(policy) if policy == "hold" => Some(true),
            Some(policy) if policy == "refuse" => Some(false),
            Some(policy) => {
                return Err(Error::new_spanned(
                    policy,
                    "a plan's policy is `refuse` or `hold`",
                ));
            }
        };
        let body;
        braced!(body in input);
        let mut plan = Self {
            head,
            prefix: prefix.clone(),
            named,
            hold,
            consts: Vec::new(),
            shown: Vec::new(),
            requests: Vec::new(),
            views: Vec::new(),
            outputs: Vec::new(),
            nodes: Vec::new(),
            actions: Vec::new(),
            boots: Vec::new(),
        };
        while !body.is_empty() {
            let doc = body.call(Attribute::parse_outer)?;
            let lead = body.call(Ident::parse_any)?;
            match lead.to_string().as_str() {
                _ if body.peek(Token![=]) => plan.nodes.push((lead, assigned(&body)?)),
                "view" if body.peek(Token![const]) => plan
                    .shown
                    .push((after::<Token![const], _>(&body)?.unwrap(), assigned(&body)?)),
                "const" => plan.consts.push((
                    body.parse()?,
                    after::<Token![:], _>(&body)?,
                    assigned(&body)?,
                )),
                "request" => {
                    let named = Named::parse(&body, prefix.as_deref(), doc)?;
                    let default = assigned(&body)?;
                    let (mut range, mut flags) = (None, Vec::new());
                    while body.parse::<Option<Token![,]>>()?.is_some() {
                        if body.peek(Ident) {
                            let flag = body.parse()?;
                            let arg = match body.peek(syn::token::Paren) {
                                true => {
                                    let content;
                                    parenthesized!(content in body);
                                    Some(content.parse()?)
                                }
                                false => None,
                            };
                            flags.push((flag, arg));
                            continue;
                        }
                        let Expr::Range(syn::ExprRange {
                            start: Some(lo),
                            end: Some(hi),
                            ..
                        }) = body.parse()?
                        else {
                            return Err(body.error("a request's range is `lo..=hi`"));
                        };
                        range = Some((*lo, *hi));
                    }
                    plan.requests.push(Request {
                        named,
                        default,
                        range,
                        flags,
                    });
                }
                "view" => {
                    let view = Named::parse(&body, prefix.as_deref(), doc)?;
                    plan.views.push((view, assigned(&body)?, put(&body)?))
                }
                "share" | "output" => {
                    let name = body.parse()?;
                    body.parse::<Token![:]>()?;
                    let (ty, value) = match fork_assigns(&body) {
                        true => (body.parse()?, assigned(&body)?),
                        false => {
                            let value: ExprStruct = body.parse()?;
                            let path = syn::TypePath {
                                qself: None,
                                path: value.path.clone(),
                            };
                            (Type::Path(path), Expr::Struct(value))
                        }
                    };
                    let target = after::<Token![=>], _>(&body)?;
                    plan.outputs.push(Output {
                        doc,
                        name,
                        ty,
                        value,
                        target,
                        share: lead == "share",
                    });
                }
                "action" => {
                    let name: Ident = body.parse()?;
                    let rpc = after::<Token![as], LitStr>(&body)?
                        .map_or(name.to_string(), |rpc| rpc.value());
                    word(&body, "resets")?;
                    let full = prefix
                        .as_ref()
                        .map_or(rpc.clone(), |prefix| format!("{prefix}.{rpc}"));
                    plan.actions.push((full, body.parse()?, doc));
                }
                "boot" => plan.boots.push((body.parse()?, assigned(&body)?)),
                _ => {
                    return Err(Error::new_spanned(
                        lead,
                        "a plan holds consts, requests, nodes, views, outputs, shares, actions and boot rules",
                    ));
                }
            }
            body.parse::<Token![;]>()?;
        }
        Ok(plan)
    }
}

/// Whether a type and then `=` are next.
fn fork_assigns(input: ParseStream) -> bool {
    let fork = input.fork();
    fork.parse::<Type>().is_ok() && fork.peek(Token![=])
}

/// What each name in scope stands for: the bits of the sources it reads, and whether one is privileged.
type Scope = HashMap<String, (u64, bool)>;

impl Plan {
    /// The bits of what `expr` reads in `scope`, and whether any is privileged; any other name of
    /// the group's is out of its reach.
    fn reads(&self, expr: &Expr, scope: &Scope) -> Result<(u64, bool)> {
        let ours = |name: &Ident| {
            (self.views.iter().map(|(view, _, _)| &view.name))
                .chain(self.nodes.iter().chain(&self.shown).map(|(name, _)| name))
                .any(|ours| ours == name)
        };
        Reads::of(expr)?.iter().try_fold((0, false), |(bits, privileged), name| match scope.get(&name.to_string()) {
            Some(&(more, also)) => Ok((bits | more, privileged | also)),
            None if ours(name) => Err(Error::new_spanned(
                name,
                format!("`{name}` is out of reach: nodes and outputs read requests, consts and the nodes before them, views also shared consts and the views before them, puts requests and consts"),
            )),
            None => Ok((bits, privileged)),
        })
    }

    /// The full name of the request `name`.
    fn request(&self, name: &Ident) -> Result<&str> {
        let found = self
            .requests
            .iter()
            .find(|request| request.named.name == *name);
        found
            .map(|request| request.named.full.as_str())
            .ok_or_else(|| Error::new_spanned(name, format!("`{name}` is no request")))
    }

    /// `named`'s facts as a [`Facts`] builder of `role` in the group, `more` before them; a plain
    /// group's requests state no role, and it describes no group. Only a `ranged` entry takes a
    /// step, which `more` holds.
    fn facts(
        &self,
        named: &Named,
        role: &str,
        ranged: bool,
        more: TokenStream,
    ) -> Result<TokenStream> {
        let (root, plain) = (&self.head.root, self.hold.is_none());
        let role = format_ident!(
            "{}",
            if plain && role == "Request" {
                "Unstated"
            } else {
                role
            }
        );
        let group = (!plain).then(|| quote!(.group(&GROUP)));
        let calls = named.facts.iter().map(|fact| match fact {
            Fact::Unit(unit) => Ok(quote!(.unit(#unit))),
            Fact::Step(word, _) if !ranged => Err(Error::new_spanned(word, "a step needs a range")),
            Fact::Step(..) => Ok(quote!()),
            Fact::Bounds(_, Bounded::Request(of)) if self.named.is_some() => {
                Err(Error::new_spanned(of, "a named group bounds no request"))
            }
            Fact::Bounds(caps, bounded) => {
                let limit = match caps {
                    true => quote!(UpperLimitOf),
                    false => quote!(LowerLimitOf),
                };
                let of = match bounded {
                    Bounded::Request(of) => self.request(of)?.to_owned(),
                    Bounded::Entry(of) => of.value(),
                };
                Ok(quote!(.relation(#root::rpc::Relation::#limit(#of))))
            }
            Fact::Confirm(how) => Ok(quote!(.confirm(#root::rpc::Confirm::#how))),
            Fact::Choice(names) => Ok(quote!(.names(#root::rpc::Named::Choice(&[#names])))),
            Fact::Bits(names) => {
                let ty = &named.ty;
                let kind = quote!(<#ty as #root::rpc::Scalar>::KIND);
                Ok(quote!(.names(#root::rpc::Named::bits(#kind, &[#names]))))
            }
        });
        let calls = calls.collect::<Result<TokenStream>>()?;
        Ok(quote!(&const { #root::rpc::Facts::new(#root::rpc::Role::#role) #group #more #calls }))
    }

    fn expand(&self) -> Result<TokenStream> {
        let Plan {
            head,
            requests,
            views,
            outputs,
            consts,
            nodes,
            shown,
            hold,
            ..
        } = self;
        let (root, name, vis) = (&head.root, &head.name, &head.vis);
        let (plain, held) = (hold.is_none(), usize::from(*hold == Some(true)));
        let prefix = self.prefix.clone().unwrap_or_else(|| name.to_string());
        let entry_name = |at: usize, full: &str| match self.named {
            Some(_) => {
                let at = proc_macro2::Literal::usize_unsuffixed(at);
                quote!(names[#at])
            }
            None => quote!(#full),
        };
        let shares_name = format_ident!("{name}Shares");
        let (req, rty) = (
            each(requests, |r| &r.named.name),
            each(requests, |r| &r.named.ty),
        );
        let vty = each(views, |v| &v.0.ty);
        let (out, oty, odoc) = (
            each(outputs, |o| &o.name),
            each(outputs, |o| &o.ty),
            each(outputs, |o| &o.doc),
        );
        let split = |path: &Expr| match path {
            Expr::Path(path) if path.path.segments.len() > 1 => {
                let mut group = path.path.clone();
                let field = group.segments.pop().map(|pair| pair.into_value().ident);
                group.segments.pop_punct();
                Ok((group, field.expect("a path of two segments has a last")))
            }
            other => Err(Error::new_spanned(
                other,
                "a share is read as `Group::share`",
            )),
        };
        let shown_split = shown
            .iter()
            .map(|(_, path)| split(path))
            .collect::<Result<Vec<_>>>()?;
        let read_split = consts
            .iter()
            .filter(|(_, ty, _)| ty.is_none())
            .map(|(_, _, path)| split(path))
            .collect::<Result<Vec<_>>>()?;
        let entry = |full: &str| quote!(#root::rpc::End::Entry(#full));
        let from: Vec<_> = (requests
            .iter()
            .map(|request| Some(entry(&request.named.full))))
        .chain(views.iter().map(|(view, _, _)| Some(entry(&view.full))))
        .chain(
            consts
                .iter()
                .map(|(_, ty, path)| ty.is_none().then(|| quote!(#root::rpc::End::Output(#path)))),
        )
        .chain(
            shown
                .iter()
                .map(|(_, path)| Some(quote!(#root::rpc::End::Output(#path)))),
        )
        .collect();
        if from.len() > 64 {
            return Err(Error::new_spanned(
                name,
                "a plan reads at most 64 requests, views and consts",
            ));
        }
        let (views_at, consts_at) = (requests.len(), requests.len() + views.len());
        let privileged = |request: &Request| request.flag("privileged").is_some();
        let mut scope: Scope = (requests.iter().enumerate())
            .map(|(at, request)| {
                (
                    request.named.name.to_string(),
                    (1 << at, privileged(request)),
                )
            })
            .chain(
                (consts.iter().enumerate())
                    .map(|(at, (name, _, _))| (name.to_string(), (1 << (consts_at + at), false))),
            )
            .collect();
        let shown_at = consts_at + consts.len();
        let shown_scope: Vec<_> = (shown.iter().enumerate())
            .map(|(at, (name, _))| (name.to_string(), (1 << (shown_at + at), false)))
            .collect();
        let put_scope: Scope = (requests.iter().map(|request| &request.named.name))
            .chain(
                consts
                    .iter()
                    .filter(|(_, ty, _)| ty.is_some())
                    .map(|(name, _, _)| name),
            )
            .filter_map(|name| {
                scope
                    .get(&name.to_string())
                    .map(|&read| (name.to_string(), read))
            })
            .collect();
        let node_privileged = nodes.iter().map(|(node, value)| {
            let read = self.reads(value, &scope)?;
            scope.insert(node.to_string(), read);
            Ok(read.1)
        });
        let node_privileged = node_privileged.collect::<Result<Vec<_>>>()?;
        let output_names = each(outputs, |output| format!("{prefix}.{}", output.name));
        let output_reads = outputs.iter().zip(&output_names).map(|(output, to)| {
            Ok((
                self.reads(&output.value, &scope)?.0,
                quote!(#root::rpc::End::Output(#to)),
            ))
        });
        let output_reads = output_reads.collect::<Result<Vec<_>>>()?;
        scope.extend(shown_scope);
        let view_reads = views.iter().enumerate().map(|(at, (view, value, _))| {
            let (bits, privileged) = self.reads(value, &scope)?;
            scope.insert(view.name.to_string(), (1 << (views_at + at), privileged));
            Ok(((bits, entry(&view.full)), privileged))
        });
        let (view_reads, view_privileged): (Vec<_>, Vec<_>) =
            view_reads.collect::<Result<Vec<_>>>()?.into_iter().unzip();
        let shown_mask = ((1u64 << shown.len()) - 1) << shown_at;
        let deferred = view_reads
            .iter()
            .fold(Vec::new(), |mut deferred, (bits, _)| {
                let later =
                    (0..deferred.len()).any(|at| deferred[at] && bits >> (views_at + at) & 1 == 1);
                deferred.push(bits & shown_mask != 0 || later);
                deferred
            });
        for ((view, value, _), _) in views
            .iter()
            .zip(&deferred)
            .filter(|(_, deferred)| **deferred)
        {
            if let Some(node) = Reads::of(value)?
                .into_iter()
                .find(|read| nodes.iter().any(|(node, _)| node == read))
            {
                return Err(Error::new_spanned(
                    node,
                    format!("`{}` reads a `view const`, so it reads no node", view.name),
                ));
            }
        }
        let edges = view_reads
            .iter()
            .chain(&output_reads)
            .flat_map(|(bits, to)| {
                (from.iter().enumerate())
                    .filter(move |&(at, _)| bits >> at & 1 == 1)
                    .filter_map(move |(_, from)| {
                        from.as_ref()
                            .map(|from| quote!(#root::rpc::Edge { from: #from, to: #to }))
                    })
            });

        let index = |at: usize| proc_macro2::Literal::usize_unsuffixed(at);
        let (count, view_count) = (index(requests.len()), index(views.len()));
        let (count_end, view_end) = (index(requests.len() + 1), index(views.len() + 1));
        let request_at = |name: &Ident| {
            requests
                .iter()
                .position(|request| request.named.name == *name)
                .ok_or_else(|| Error::new_spanned(name, format!("`{name}` is no request")))
        };
        let bounded = |name: &Ident| {
            (requests.iter().flat_map(|request| &request.named.facts))
                .any(|fact| matches!(fact, Fact::Bounds(_, Bounded::Request(of)) if of == name))
        };
        let checks = requests.iter().enumerate().filter_map(|(at, request)| {
            let (check, ty) = (request.flag("checked")??, &request.named.ty);
            let admit = format_ident!("admit_{at}");
            Some(quote! {
                fn #admit(args: &[u8], range: Option<&#root::rpc::Range>, out: &mut [u8]) -> Result<(), #root::rpc::RpcError> {
                    #root::declare::checked::<#ty>(args, range, out, #check)
                }
            })
        });
        let checks = checks.collect::<Vec<_>>();
        let request_fields = requests.iter().enumerate().map(|(field, request)| {
            let (ty, full, at) = (&request.named.ty, &request.named.full, index(field));
            let step = request.named.facts.iter().find_map(|fact| match fact {
                Fact::Step(_, step) => Some(quote!(.step((#step) as #ty as f64))),
                _ => None,
            });
            let range = request.range.iter().map(|(lo, hi)| {
                quote!(.range(&const { #root::rpc::Range::float((#lo) as #ty as f64, (#hi) as #ty as f64) #step }))
            });
            let ranged = request.range.is_some();
            let facts = self.facts(&request.named, "Request", ranged, quote!(#(#range)*))?;
            let flags = ["persistent", "privileged", "checked", "publishes"];
            if let Some((flag, _)) = (request.flags.iter()).find(|(flag, _)| !flags.contains(&flag.to_string().as_str())) {
                return Err(Error::new_spanned(flag, "a request's flag is `persistent`, `privileged`, `checked(check)` or `publishes(target)`"));
            }
            let (persistent, privileged) = (request.flag("persistent").is_some(), privileged(request));
            let clamp = match bounded(&request.named.name) {
                true => quote!(Some(#root::declare::clamp::<#ty>)),
                false => quote!(None),
            };
            let admit = match request.flag("checked") {
                Some(_) => format_ident!("admit_{field}").into_token_stream(),
                None => quote!(#root::declare::admit::<#ty>),
            };
            let named = entry_name(field, full);
            Ok(quote!(#root::declare::Field {
                spec: #root::declare::request(#named, <#ty as #root::rpc::Scalar>::KIND, #persistent, #privileged)
                    .described(#facts),
                at: #name::REQUESTS[#at],
                holds: #root::declare::Holds::Request(#admit, #clamp),
            }))
        });
        let request_fields = request_fields.collect::<Result<Vec<_>>>()?;
        let decode_at = (0..requests.len()).map(index).collect::<Vec<_>>();
        let decode_end = (1..=requests.len()).map(index).collect::<Vec<_>>();
        let decode = quote! {
            #(#[allow(unused_variables)] let #req: #rty = #root::declare::get(requests, #name::REQUESTS[#decode_at])?;)*
        };
        let (typed, tvalue): (Vec<_>, Vec<_>) = consts
            .iter()
            .filter_map(|(name, ty, value)| {
                ty.as_ref()
                    .map(|ty| (name, quote!({ let value: #ty = #value; value })))
            })
            .unzip();
        let typed_bind = quote!(#(#[allow(unused_variables)] let #typed = #tvalue;)*);
        let consts_bind = consts.iter().map(|(cname, ty, value)| match ty {
            Some(ty) => Ok(quote!(#[allow(unused_variables)] let #cname: #ty = #value;)),
            None => split(value).map(|(group, field)| {
                quote! {
                    let #cname = <S as #root::declare::Has<#group>>::get(s).state.shares.next
                        .map(|next| next.#field)
                        .ok_or(#root::device::Refusal::from(<#group>::#field))?;
                }
            }),
        });
        let consts_bind = consts_bind.collect::<Result<Vec<_>>>()?;
        let put_fns = views.iter().enumerate().filter_map(|(at, (view, _, put))| {
            let (request, put) = put.as_ref()?;
            Some((at, view, request, put))
        });
        let put_fns = put_fns.map(|(at, view, request, put)| {
            self.reads(&Expr::Closure(put.clone()), &put_scope)?;
            let ([written], body) = (&put.inputs.iter().collect::<Vec<_>>()[..], &put.body) else {
                return Err(Error::new_spanned(put, "a put is a closure of the value written"));
            };
            let target = &requests[request_at(request)?];
            let (fname, vty, tty) = (format_ident!("put_{at}"), &view.ty, &target.named.ty);
            Ok(quote! {
                #[allow(unused_variables)]
                fn #fname(args: &[u8], requests: &[u8], out: &mut #root::rpc::Reply) -> Result<(), #root::rpc::RpcError> {
                    #decode
                    #typed_bind
                    let #written: #vty = <#vty as #root::rpc::Scalar>::decode(args)?;
                    let value: #tty = #body;
                    value.encode(out)
                }
            })
        });
        let put_fns = put_fns.collect::<Result<Vec<_>>>()?;
        let boots = self.boots.iter().map(|(request, rule)| {
            self.reads(&Expr::Closure(rule.clone()), &put_scope)?;
            let ([restart], body) = (&rule.inputs.iter().collect::<Vec<_>>()[..], &rule.body) else {
                return Err(Error::new_spanned(rule, "a boot rule is a closure of the restart"));
            };
            let at = request_at(request)?;
            let (ty, at) = (&requests[at].named.ty, index(at));
            Ok(quote!(#root::declare::Plan::parts(&mut me.state).set::<#ty>(#at, { let #restart: #root::device::Restart = restart; #body })?;))
        });
        let boots = boots.collect::<Result<Vec<_>>>()?;
        let boot = (!boots.is_empty()).then(|| {
            quote! {
                #[allow(unused_variables)]
                fn boot<S, A: #root::declare::At<S, Group = #name>>(s: &mut S, restart: #root::device::Restart) -> Result<(), #root::rpc::RpcError> {
                    let me = A::at(s);
                    let requests = me.state.requests(false);
                    #decode
                    #typed_bind
                    #(#boots)*
                    Ok(())
                }
            }
        });
        let boot_step = match boot {
            Some(_) => quote!(Some(boot::<S, A>)),
            None => quote!(None),
        };
        let view_fields = views.iter().enumerate().map(|(at, (view, _, put))| {
            let (ty, full) = (&view.ty, &view.full);
            let written = put.iter().map(|(request, _)| self.request(request)).collect::<Result<Vec<_>>>()?;
            let written = (!plain).then(|| quote!(#(.relation(#root::rpc::Relation::ViewOf(#written)))*));
            let facts = self.facts(view, "View", false, quote!(#written))?;
            let named = entry_name(requests.len() + at, full);
            let (access, holds, privileged) = match put {
                Some((request, _)) => {
                    let target = request_at(request)?;
                    let (put, privileged, target) = (format_ident!("put_{at}"), privileged(&requests[target]), index(target));
                    (quote!(RW), quote!(Some((#target, #put))), privileged)
                }
                None => (quote!(READ), quote!(None), false),
            };
            let privileged = privileged.then(|| quote!(.privileged()));
            let at = index(at);
            Ok(quote!(#root::declare::Field {
                spec: #root::rpc::RpcSpec::prop(#named, <#ty as #root::rpc::Scalar>::KIND, #root::rpc::Access::#access)
                    .announced().described(#facts) #privileged,
                at: #name::VIEWS[#at],
                holds: #root::declare::Holds::View(#holds),
            }))
        });
        let view_fields = view_fields.collect::<Result<Vec<_>>>()?;
        let action_fields = self.actions.iter().enumerate().map(|(at, (full, reset, _))| {
            let (target, privileged) = match reset {
                Some(reset) => {
                    let target = request_at(reset)?;
                    let (privileged, target) = (privileged(&requests[target]), index(target));
                    (quote!(Some(#target)), privileged)
                }
                None => (quote!(None), !requests.is_empty() && requests.iter().all(privileged)),
            };
            let privileged = privileged.then(|| quote!(.privileged()));
            let described = (!plain).then(|| quote!(.described(&const { #root::rpc::Facts::new(#root::rpc::Role::Action).group(&GROUP) })));
            let named = entry_name(requests.len() + views.len() + at, full);
            Ok(quote!(#root::declare::Field {
                spec: #root::rpc::RpcSpec::action(#named) #described #privileged,
                at: 0,
                holds: #root::declare::Holds::Reset(#target),
            }))
        });
        let action_fields = action_fields.collect::<Result<Vec<_>>>()?;
        let conflict_field = (*hold == Some(true)).then(|| {
            let conflict = format!("{prefix}.conflict");
            quote!(#root::declare::Field {
                spec: #root::rpc::RpcSpec::prop(#conflict, <#root::device::Reason as #root::rpc::Scalar>::KIND, #root::rpc::Access::READ)
                    .announced().described(&const { #root::rpc::Facts::new(#root::rpc::Role::Reason).group(&GROUP) }),
                at: 0,
                holds: #root::declare::Holds::Conflict,
            },)
        });
        let entries = requests.len() + views.len() + self.actions.len() + held;
        let default = each(requests, |r| &r.default);
        let arg = each(&head.args, |(arg, _)| arg);
        let mut runs = (consts.iter().map(|(_, _, value)| value))
            .chain(nodes.iter().map(|(_, value)| value))
            .chain(views.iter().map(|(_, value, _)| value))
            .chain(
                outputs
                    .iter()
                    .flat_map(|output| [&output.value].into_iter().chain(&output.target)),
            )
            .chain(
                requests
                    .iter()
                    .filter_map(|request| request.flag("publishes").flatten()),
            );
        let read = |exprs: &mut dyn Iterator<Item = &Expr>| {
            exprs
                .map(Reads::of)
                .collect::<Result<Vec<_>>>()
                .map(|read| read.concat())
        };
        let (unkept, run) = (read(&mut self.named.iter())?, read(&mut runs));
        let (kept, kept_ty): (Vec<_>, Vec<_>) = (head.args.iter())
            .filter(|(arg, _)| {
                !unkept.contains(arg) || run.as_ref().map_or(true, |run| run.contains(arg))
            })
            .map(|(arg, ty)| (arg, ty))
            .unzip();
        let bind = quote!(#(#[allow(unused_variables)] let #kept = &me.#kept;)*);
        let target = each(outputs, |output| output.target.as_ref());
        let signalled = (outputs.iter().zip(&target))
            .filter_map(|(output, target)| target.map(|target| (&output.name, target)));
        let (signalled, signal_target): (Vec<_>, Vec<_>) = signalled.unzip();
        let shares: Vec<_> = (outputs.iter().zip(&output_names))
            .filter(|(output, _)| output.share)
            .collect();
        let (share, sdoc, share_name) = (
            each(&shares, |(output, _)| &output.name),
            each(&shares, |(output, _)| &output.doc),
            each(&shares, |(_, full)| *full),
        );
        let (read_group, read_field): (Vec<_>, Vec<_>) = read_split.into_iter().unzip();
        let (shown_group, shown_field): (Vec<_>, Vec<_>) = shown_split.into_iter().unzip();
        let shown_name = each(shown, |(name, _)| name);
        let (node, nvalue) = (
            each(nodes, |(node, _)| node),
            each(nodes, |(_, value)| value),
        );
        let split_views = |later: bool| {
            (views
                .iter()
                .enumerate()
                .zip(&deferred)
                .zip(&view_privileged))
            .filter(move |((_, deferred), _)| **deferred == later)
            .map(|(((at, (view, value, _)), _), privileged)| {
                (
                    &view.name,
                    &view.ty,
                    value,
                    index(at),
                    index(at + 1),
                    *privileged,
                )
            })
            .collect::<Vec<_>>()
        };
        let (planned, later) = (split_views(false), split_views(true));
        let (pview, pvty, pvalue, pat, pend, ppriv) = (
            each(&planned, |v| v.0),
            each(&planned, |v| v.1),
            each(&planned, |v| v.2),
            each(&planned, |v| &v.3),
            each(&planned, |v| &v.4),
            each(&planned, |v| v.5),
        );
        let (dview, dvty, dvalue, dat, dend, dpriv) = (
            each(&later, |v| v.0),
            each(&later, |v| v.1),
            each(&later, |v| v.2),
            each(&later, |v| &v.3),
            each(&later, |v| &v.4),
            each(&later, |v| v.5),
        );
        let ovalue = each(outputs, |output| &output.value);
        let (has, at_trait) = (quote!(#root::declare::Has), quote!(#root::declare::At));
        let bounds = quote!(A: #at_trait<S, Group = #name>, #(S: #has<#read_group>,)* #(S: #has<#shown_group>,)*);
        let show = (!later.is_empty()).then(|| quote! {
            #[allow(unused_variables, clippy::let_unit_value)]
            fn show<S, A>(s: &mut S) -> Result<(), #root::device::Refusal> where #bounds {
                #(#consts_bind)*
                #(let #shown_name = <S as #has<#shown_group>>::get(s).state.shares.next
                    .map(|next| next.#shown_field)
                    .ok_or(#root::device::Refusal::from(<#shown_group>::#shown_field))?;)*
                let me = A::at(s);
                let requests = me.state.requests(true);
                #decode
                #bind
                let views = me.state.views();
                #(#[allow(unused_variables)] let #pview: #pvty = #root::declare::get(views, #name::VIEWS[#pat])?;)*
                #(let #dview: #dvty = #root::declare::planned(#dpriv, || Ok(#dvalue))?;
                #root::declare::set(&mut views[#name::VIEWS[#dat]..#name::VIEWS[#dend]], #dview)?;)*
                Ok(())
            }
        });
        let show_step = match show {
            Some(_) => quote!(Some(show::<S, A>)),
            None => quote!(None),
        };
        let published: Vec<_> = (requests.iter().enumerate())
            .filter_map(|(at, request)| {
                Some((request.flag("publishes")??, &request.named.ty, index(at)))
            })
            .collect();
        let (ptarget, pty, pat_request) = (
            each(&published, |p| p.0),
            each(&published, |p| p.1),
            each(&published, |p| &p.2),
        );
        let publish = (!signalled.is_empty() || !ptarget.is_empty()).then(|| {
            quote! {
                fn publish<S, A: #at_trait<S, Group = #name>>(s: &mut S) {
                    let me = &*A::at(s);
                    #bind
                    if let Some(live) = me.state.shares.live {
                        #((#signal_target).publish(live.#signalled);)*
                    }
                    #((#ptarget).publish(me.state.get::<#pty>(#name::REQUESTS[#pat_request]));)*
                }
            }
        });
        let publish_step = match publish {
            Some(_) => quote!(Some(publish::<S, A>)),
            None => quote!(None),
        };
        let kinds = |tys: &[&Type]| quote!([#(<#tys as #root::rpc::Scalar>::KIND),*]);
        let (request_kinds, view_kinds) = (kinds(&rty), kinds(&vty));
        let (declared, params) = head.declare(quote! {
            #(#[doc = concat!("`", stringify!(#kept), "`, as `new` took it.")] #kept: #kept_ty,)*
            #[doc(hidden)]
            pub state: #root::declare::Planned<#shares_name, { #name::BYTES }, { #name::REQUESTS[#count] }, #held>,
        }, self.named.is_some());
        let field_list =
            quote!([#(#request_fields,)* #(#view_fields,)* #(#action_fields,)* #conflict_field]);
        let (fields, fields_fn) = match &self.named {
            Some(fields) => (
                quote!(#fields),
                quote! {
                    /// Its entries under `names`, in its order, each privileged if `privileged` is.
                    pub const fn fields(names: &[&'static str; #entries], privileged: bool) -> [#root::declare::Field; #entries] {
                        let (mut fields, mut at) = (#field_list, 0);
                        while privileged && at < #entries {
                            fields[at].spec.access = fields[at].spec.access.privileged();
                            at += 1;
                        }
                        fields
                    }
                },
            ),
            None => (quote!(&FIELDS), quote!()),
        };
        let fields_static = self.named.is_none().then(|| {
            quote! {
                /// Its entries.
                static FIELDS: [#root::declare::Field; #entries] = #field_list;
            }
        });
        let group_static = (!plain).then(|| quote! {
            /// The group, the edges from each entry or share its views and outputs read, and the outputs.
            static GROUP: #root::rpc::GroupFacts = #root::rpc::GroupFacts::new(#prefix).edges(&[#(#edges),*], &[#(#output_names),*]);
        });
        let groups_fn = (!plain).then(|| {
            quote! {
                fn groups(&self, visit: &mut dyn FnMut(&'static #root::rpc::GroupFacts)) {
                    visit(&GROUP)
                }
            }
        });
        // A named group's names are the ones `new` takes, which no type states.
        let entries_said = (requests.iter().map(|r| (&r.named.full, &r.named.doc)))
            .chain(views.iter().map(|(view, _, _)| (&view.full, &view.doc)))
            .chain(self.actions.iter().map(|(full, _, doc)| (full, doc)))
            .filter(|_| self.named.is_none());
        let entries_said = entries_said.map(|(full, doc)| (quote!(Entry(#full)), said(doc)));
        let group_said = (!plain).then(|| (quote!(Group(#prefix)), said(&head.attrs)));
        let (about, sentence): (Vec<_>, Vec<_>) = (group_said.into_iter().chain(entries_said))
            .filter(|(_, sentence)| !sentence.is_empty())
            .unzip();
        let request_doc = each(requests, |r| {
            format!("The `{}` request as it runs.", r.named.name)
        });
        Ok(quote! {
            #declared

            #[doc(hidden)]
            #[derive(Clone, Copy)]
            #vis struct #shares_name { #(#(#odoc)* pub #out: #oty,)* }

            impl #name {
                #(#(#sdoc)*
                #[allow(non_upper_case_globals)]
                #vis const #share: &'static str = #share_name;)*

                /// Where each request's bytes start, and where they end.
                const REQUESTS: [usize; #count_end] = #root::declare::spans::<#count, #count_end>(#request_kinds);

                /// Where each view's bytes start, and where they end.
                const VIEWS: [usize; #view_end] = #root::declare::spans::<#view_count, #view_end>(#view_kinds);

                /// The bytes its requests, the ones that last ran and its views take.
                const BYTES: usize = 2 * #name::REQUESTS[#count] + #name::VIEWS[#view_count];

                #(#[doc = #request_doc]
                pub fn #req(&self) -> #rty {
                    self.state.get(#name::REQUESTS[#decode_at])
                })*
            }

            /// The group's plan, named only through it.
            const _: () = {
                #[allow(unused_imports)]
                use #root::{rpc::Publish as _, rpc::Scalar as _};

                #group_static
                #fields_static
                #(#checks)*
                #(#put_fns)*

                impl #name {
                    #fields_fn

                    /// Creates the group at its defaults.
                    pub fn new(#params) -> Self {
                        let defaults = {
                            #(#[allow(unused_variables)] let #arg = &#arg;)*
                            let mut defaults = [0; #name::REQUESTS[#count]];
                            #(#root::declare::set::<#rty>(&mut defaults[#name::REQUESTS[#decode_at]..#name::REQUESTS[#decode_end]], #default)
                                .expect("a default encodes");)*
                            defaults
                        };
                        Self { #(#kept,)* state: #root::declare::Planned::new(#fields, defaults) }
                    }
                }

                #[allow(unused_variables, clippy::let_unit_value, clippy::unused_unit)]
                fn plan<S, A>(s: &mut S, ran: bool) -> Result<(), #root::device::Refusal> where #bounds {
                    #(#consts_bind)*
                    let me = A::at(s);
                    let requests = me.state.requests(ran);
                    #decode
                    #bind
                    #(let #node = #root::declare::planned(#node_privileged, || Ok(#nvalue))?;)*
                    #(let #out: #oty = #ovalue;)*
                    #(let #pview: #pvty = #root::declare::planned(#ppriv, || Ok(#pvalue))?;)*
                    let views = me.state.views();
                    #(#root::declare::set(&mut views[#name::VIEWS[#pat]..#name::VIEWS[#pend]], #pview)?;)*
                    me.state.shares.next = Some(#shares_name { #(#out,)* });
                    Ok(())
                }

                #show
                #boot
                #publish

                impl<S, A> #root::declare::Part<S, A> for #name where #bounds {
                    const MEMBER: #root::declare::Member<S> = #root::declare::Member::Group(#root::declare::Step {
                        state: |s| &mut A::at(s).state,
                        boot: #boot_step,
                        plan: plan::<S, A>,
                        show: #show_step,
                        publish: #publish_step,
                    });

                    #groups_fn
                }

                impl #root::declare::Counted for #name {
                    const ENTRIES: usize = #entries;
                    const READS: &'static [&'static str] = &[#(<#read_group>::#read_field),*];
                    const SHARES: &'static [&'static str] = &[#(#share_name),*];

                    #[allow(unused_variables)]
                    fn sentences(visit: &mut dyn FnMut(#root::declare::Subject, &'static str)) {
                        #(visit(#root::declare::Subject::#about, #sentence);)*
                    }
                }
            };
        })
    }
}

/// `name: Type = init`, a field of a board.
struct Field {
    attrs: Vec<Attribute>,
    name: Ident,
    ty: Type,
    init: Expr,
}

impl Parse for Field {
    fn parse(input: ParseStream) -> Result<Self> {
        let (attrs, (name, ty)) = (input.call(Attribute::parse_outer)?, typed(input)?);
        Ok(Self {
            attrs,
            name,
            ty,
            init: assigned(input)?,
        })
    }
}

/// A struct declared with `settings!`: its groups and readouts.
struct Settings {
    head: Head,
    streams: Option<Expr>,
    fields: Vec<Field>,
}

impl Parse for Settings {
    fn parse(input: ParseStream) -> Result<Self> {
        let head: Head = input.parse()?;
        let streams = match word(input, "streams")? {
            true => {
                let streams;
                parenthesized!(streams in input);
                Some(streams.parse()?)
            }
            false => None,
        };
        let content;
        braced!(content in input);
        let root = &head.root;
        let standard = Field {
            attrs: vec![syn::parse_quote!(#[doc = "The standard settings."])],
            name: format_ident!("standard"),
            ty: syn::parse_quote!(#root::device::Standard),
            init: syn::parse_quote!(#root::device::Standard::new()),
        };
        let fields = content.parse_terminated(Field::parse, Token![,])?;
        Ok(Self {
            head,
            streams,
            fields: std::iter::once(standard).chain(fields).collect(),
        })
    }
}

impl Settings {
    fn expand(&self) -> TokenStream {
        let (root, name) = (&self.head.root, &self.head.name);
        let counted = quote!(#root::declare::Counted);
        let streams = (self.streams.iter()).map(
            |streams| quote!(const STREAMS: &'static [&'static #root::data::StreamDef] = #streams;),
        );
        let checked = (self.streams.iter())
            .map(|streams| quote!(const _: usize = #root::data::named_columns(#streams);));
        let (field, ty, attrs, init) = (
            each(&self.fields, |f| &f.name),
            each(&self.fields, |f| &f.ty),
            each(&self.fields, |f| &f.attrs),
            each(&self.fields, |f| &f.init),
        );
        let (declared, params) = self
            .head
            .declare(quote!(#(#(#attrs)* #field: #ty,)*), false);
        let count = self.fields.len();
        let listed = &ty[1..];
        let joined = |list: TokenStream| {
            let lists = quote!(&[#(<#ty as #counted>::#list),*]);
            quote!(&#root::declare::joined::<{ #root::declare::total(#lists) }>(#lists))
        };
        let (reads, shares) = (joined(quote!(READS)), joined(quote!(SHARES)));
        let place = each(&self.fields, |f| format_ident!("__at_{}", f.name));
        let part = each(&place, |place| quote!(#root::declare::Part<#name, #place>));
        let groups = quote!([#((<#ty as #counted>::READS, <#ty as #counted>::SHARES),)*]);
        let spelled = each(&self.fields, |f| f.ty.to_token_stream().to_string());
        let (unique, unique_ty): (Vec<_>, Vec<_>) = (self.fields.iter())
            .filter(|f| {
                spelled
                    .iter()
                    .filter(|other| **other == f.ty.to_token_stream().to_string())
                    .count()
                    == 1
            })
            .map(|f| (&f.name, &f.ty))
            .unzip();
        quote! {
            #declared

            impl #name {
                /// Creates the board with its declared initial values.
                pub fn new(#params) -> Self {
                    Self { #(#field: #init,)* }
                }

                /// The order a commit plans its groups in.
                const PLACES: [usize; #count] = #root::declare::order(#groups);
            }

            /// Where it keeps each part.
            const _: () = {
                #(#[allow(non_camel_case_types)]
                enum #place {}

                impl #root::declare::At<#name> for #place {
                    type Group = #ty;
                    fn at(s: &mut #name) -> &mut #ty {
                        &mut s.#field
                    }
                })*

                impl #name {
                    /// Its parts.
                    const MEMBERS: [#root::declare::Member<Self>; #count] = [#(<#ty as #part>::MEMBER),*];
                    /// Its parts sorted into groups and readouts, and where each entry lies.
                    const SORTED: #root::declare::Sorted<Self, #count, { #root::declare::groups(&#name::MEMBERS) }, { #count - #root::declare::groups(&#name::MEMBERS) }, { <#name as #counted>::ENTRIES }> =
                        #root::declare::sorted(#name::MEMBERS, #name::PLACES, [0, #(<#listed as #counted>::ENTRIES),*]);
                }

                impl #root::declare::Board for #name {
                    const ORDER: &'static [Option<#root::declare::Step<Self>>] =
                        &{ #name::SORTED.order };
                    const UP: &'static [u64] = &#root::declare::upstream(#groups, #name::PLACES);
                    const PLANS: &'static [#root::declare::Reach<Self, dyn #root::declare::Plan>] = &{ #name::SORTED.plans };
                    const READOUTS: &'static [#root::declare::Reach<Self, dyn #root::declare::Readout>] = &{ #name::SORTED.readouts };

                    fn place(at: usize) -> Option<#root::declare::Place> {
                        const TABLE: &[#root::declare::Place] = &{ #name::SORTED.table };
                        TABLE.get(at).copied()
                    }

                    fn standard(&self) -> &#root::device::Standard {
                        &self.standard
                    }

                    fn groups(&self, visit: &mut dyn FnMut(&'static #root::rpc::GroupFacts)) {
                        #(<#ty as #part>::groups(&self.#field, visit);)*
                    }
                }
            };

            #(impl #root::declare::Has<#unique_ty> for #name {
                fn get(&mut self) -> &mut #unique_ty {
                    &mut self.#unique
                }
            })*

            impl #root::rpc::Columns for #name {
                #(#streams)*
            }

            #(#checked)*

            impl #counted for #name {
                const ENTRIES: usize = 0 #(+ <#listed as #counted>::ENTRIES)*;
                const READS: &'static [&'static str] = #reads;
                const SHARES: &'static [&'static str] = #shares;

                fn sentences(visit: &mut dyn FnMut(#root::declare::Subject, &'static str)) {
                    #(<#ty as #counted>::sentences(visit);)*
                }
            }
        }
    }
}
