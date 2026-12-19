//! Engine-interface debt: each engine branch in shared code and each default-bodied method of `Source`, `BatchSink` and every trait object their members hand out (`Catalog`) is a ledger line that only shrinks.

use std::collections::{BTreeSet, HashMap};

use syn::parse::discouraged::Speculative;
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::visit_mut::{self, VisitMut};
use syn::{
    Attribute, BinOp, Block, Expr, ExprBinary, ExprLet, ExprMatch, ExprPath, ExprStruct,
    GenericArgument, GenericParam, ImplItem, Item, ItemEnum, ItemImpl, ItemMacro, ItemTrait, Local,
    Macro, Meta, Pat, PatIdent, PatStruct, PatTuple, PatTupleStruct, PathArguments, Stmt, Token,
    TraitItem, Type, TypeParamBound, UnOp, UseTree, WherePredicate,
};

use crate::error_code_ratchet::product_texts;
use crate::invariant_ratchets::rel;
use crate::site_ledger::{hold, number};

// ratchet-pin: engine-branch-sites (review 2027-02-01) count tests/offline/ledgers/engine-branches.txt ^[^#[:space:]]+\.rs::
// ratchet-pin: source-trait-default-sites (review 2027-02-01) count tests/offline/ledgers/source-trait-defaults.txt ^[^#[:space:]]+\.rs::

/// Name and defining file of every enum whose variants name an engine.
const ENGINE_ENUMS: &[(&str, &str)] = &[
    ("SourceType", "crates/rivet-core/src/engine.rs"),
    ("CdcEngineOpts", "crates/rivet-source/src/source/cdc/mod.rs"),
    ("SourceEngine", "src/load/cdc.rs"),
    ("NanosSource", "crates/rivet-core/src/types/mod.rs"),
    ("SqlEngine", "crates/rivet-core/src/sql/dialect.rs"),
];

/// The dialect module, the capability seam and the engine assembly: the shared files whose engine matches are the engine interface itself, not a decision in shared code.
const ENGINE_INTERFACE_HOMES: &[&str] = &[
    "crates/rivet-core/src/sql/dialect.rs",
    "crates/rivet-config/src/config/capability.rs",
    "src/engines.rs",
    "tests/common/readiness.rs",
];

/// The dispatch enum whose variants name the per-engine source directories and the engines every other enum is compared to.
const ENGINE_ENUM_OF_DIRS: &str = "SourceType";

/// The traits whose default-bodied methods are ledgered.
const LEDGERED_TRAITS: &[&str] = &["Source", "BatchSink"];

const REMEDY_ENGINE: &str = "a decision on the engine belongs behind the engine interface (a trait step, the dialect module or a capability answer), not in shared code";

const REMEDY_DEFAULTS: &str = "a default body lets an engine skip a decision; make the method required or answer it as a capability";

const REMEDY_EVASION: &str = "an engine enum is named by its own name so the ledger can read it: no alias, rename, re-export, const or qualified path of it";

/// An engine enum with its variants read from its definition.
struct EngineEnum {
    name: String,
    variants: Vec<String>,
}

/// The attributes of an item, for the item kinds that can hold code.
fn item_attrs(i: &Item) -> &[Attribute] {
    #[expect(clippy::wildcard_enum_match_arm)]
    match i {
        Item::Fn(x) => &x.attrs,
        Item::Mod(x) => &x.attrs,
        Item::Impl(x) => &x.attrs,
        Item::Trait(x) => &x.attrs,
        Item::Const(x) => &x.attrs,
        Item::Static(x) => &x.attrs,
        Item::Use(x) => &x.attrs,
        Item::Macro(x) => &x.attrs,
        Item::Struct(x) => &x.attrs,
        Item::Enum(x) => &x.attrs,
        Item::Type(x) => &x.attrs,
        _ => &[],
    }
}

/// The attributes of an impl item.
fn impl_item_attrs(i: &ImplItem) -> &[Attribute] {
    #[expect(clippy::wildcard_enum_match_arm)]
    match i {
        ImplItem::Fn(x) => &x.attrs,
        ImplItem::Const(x) => &x.attrs,
        ImplItem::Type(x) => &x.attrs,
        ImplItem::Macro(x) => &x.attrs,
        _ => &[],
    }
}

/// The attributes of a trait item.
fn trait_item_attrs(i: &TraitItem) -> &[Attribute] {
    #[expect(clippy::wildcard_enum_match_arm)]
    match i {
        TraitItem::Fn(x) => &x.attrs,
        TraitItem::Const(x) => &x.attrs,
        TraitItem::Type(x) => &x.attrs,
        TraitItem::Macro(x) => &x.attrs,
        _ => &[],
    }
}

/// The attributes of a statement.
fn stmt_attrs(s: &Stmt) -> &[Attribute] {
    match s {
        Stmt::Local(x) => &x.attrs,
        Stmt::Item(x) => item_attrs(x),
        Stmt::Macro(x) => &x.attrs,
        Stmt::Expr(..) => &[],
    }
}

/// Whether a `cfg` predicate holds only under `cfg(test)`.
fn cfg_is_test(m: &Meta) -> bool {
    match m {
        Meta::Path(p) => p.is_ident("test"),
        Meta::List(l) => {
            let Ok(kids) = l.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            else {
                return false;
            };
            if l.path.is_ident("all") {
                kids.iter().any(cfg_is_test)
            } else if l.path.is_ident("any") {
                !kids.is_empty() && kids.iter().all(cfg_is_test)
            } else {
                false
            }
        }
        Meta::NameValue(nv) => {
            nv.path.is_ident("feature")
                && matches!(&nv.value, syn::Expr::Lit(l) if matches!(&l.lit, syn::Lit::Str(s) if s.value() == "testkit"))
        }
    }
}

/// Whether the attributes make the item test-only: `cfg(test)`, or the rivet-core `testkit` feature no release build turns on.
fn test_only(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|a| {
        a.path().is_ident("test")
            || (a.path().is_ident("cfg") && a.parse_args::<Meta>().is_ok_and(|m| cfg_is_test(&m)))
    })
}

/// Removes every `cfg(test)` item, statement and match arm from a parsed file.
struct StripTests;

impl VisitMut for StripTests {
    fn visit_file_mut(&mut self, f: &mut syn::File) {
        f.items.retain(|i| !test_only(item_attrs(i)));
        visit_mut::visit_file_mut(self, f);
    }

    fn visit_item_mod_mut(&mut self, m: &mut syn::ItemMod) {
        if let Some((_, items)) = &mut m.content {
            items.retain(|i| !test_only(item_attrs(i)));
        }
        visit_mut::visit_item_mod_mut(self, m);
    }

    fn visit_item_impl_mut(&mut self, m: &mut ItemImpl) {
        m.items.retain(|i| !test_only(impl_item_attrs(i)));
        visit_mut::visit_item_impl_mut(self, m);
    }

    fn visit_item_trait_mut(&mut self, m: &mut ItemTrait) {
        m.items.retain(|i| !test_only(trait_item_attrs(i)));
        visit_mut::visit_item_trait_mut(self, m);
    }

    fn visit_block_mut(&mut self, b: &mut Block) {
        b.stmts.retain(|s| !test_only(stmt_attrs(s)));
        visit_mut::visit_block_mut(self, b);
    }

    fn visit_expr_match_mut(&mut self, m: &mut ExprMatch) {
        m.arms.retain(|a| !test_only(&a.attrs));
        visit_mut::visit_expr_match_mut(self, m);
    }
}

/// The items of a file as `syn::File` parses them, a top-level test-only inline `mod` skipped unparsed.
fn parse_items_skipping_test_mods(input: syn::parse::ParseStream) -> syn::Result<syn::File> {
    let attrs = input.call(Attribute::parse_inner)?;
    let mut items = Vec::new();
    while !input.is_empty() {
        let fork = input.fork();
        if fork
            .call(Attribute::parse_outer)
            .is_ok_and(|a| test_only(&a))
            && fork.parse::<syn::Visibility>().is_ok()
            && fork.peek(Token![mod])
            && fork.peek2(syn::Ident)
            && fork.peek3(syn::token::Brace)
            && fork.parse::<Token![mod]>().is_ok()
            && fork.parse::<syn::Ident>().is_ok()
            && fork.parse::<proc_macro2::TokenTree>().is_ok()
        {
            input.advance_to(&fork);
            continue;
        }
        items.push(input.parse()?);
    }
    Ok(syn::File {
        shebang: None,
        frontmatter: None,
        attrs,
        items,
    })
}

/// `text` parsed as a file with its test-only code removed.
fn parse_product(file: &str, text: &str) -> syn::File {
    let parsed = if text.starts_with('\u{feff}') || text.starts_with("#!") {
        syn::parse_file(text)
    } else {
        syn::parse::Parser::parse_str(parse_items_skipping_test_mods, text)
    };
    let mut ast = parsed.unwrap_or_else(|e| panic!("{file}: syn cannot parse it: {e}"));
    StripTests.visit_file_mut(&mut ast);
    ast
}

/// Every product file of `src/` and `crates/` with its repo-relative path and text, from the one read `product_texts` makes per tree.
fn product_sources() -> Vec<(String, String)> {
    ["src", "crates"]
        .into_iter()
        .flat_map(product_texts)
        .map(|(path, text)| (rel(&path), text))
        .collect()
}

/// The files of `sources` that `keep` selects, in order, parsed with test-only code removed.
fn parse_where(
    sources: &[(String, String)],
    keep: impl Fn(&str) -> bool,
) -> Vec<(String, syn::File)> {
    sources
        .iter()
        .filter(|(r, _)| keep(r))
        .map(|(r, text)| (r.clone(), expand_enum_declarations(parse_product(r, text))))
        .collect()
}

/// Every file of `sources` parsed with test-only code removed.
fn parse_all(sources: &[(String, String)]) -> Vec<(String, syn::File)> {
    parse_where(sources, |_| true)
}

/// The engine enums, read from the parse of their defining files only.
fn engine_enums_of(sources: &[(String, String)]) -> Vec<EngineEnum> {
    engine_enums(&parse_where(sources, |r| {
        ENGINE_ENUMS.iter().any(|(_, home)| *home == r)
    }))
}

/// The engine module names under `source`: the variants of the dispatch enum, lower-cased, read from its definition in `sources`.
pub(crate) fn engine_module_names(sources: &[(String, String)]) -> Vec<String> {
    engine_enums_of(sources)
        .iter()
        .filter(|e| e.name == ENGINE_ENUM_OF_DIRS)
        .flat_map(|e| e.variants.iter())
        .map(|v| v.to_lowercase())
        .collect()
}

/// A file with every `enum_with_all! { enum .. }` invocation read as the enum it declares.
fn expand_enum_declarations(mut ast: syn::File) -> syn::File {
    for item in &mut ast.items {
        if let Item::Macro(m) = item
            && m.mac
                .path
                .segments
                .last()
                .is_some_and(|s| s.ident == "enum_with_all")
            && let Ok(declared) = syn::parse2::<ItemEnum>(m.mac.tokens.clone())
        {
            *item = Item::Enum(declared);
        }
    }
    ast
}

/// The engine enums, their variants read from the files that define them.
fn engine_enums(files: &[(String, syn::File)]) -> Vec<EngineEnum> {
    ENGINE_ENUMS
        .iter()
        .map(|(name, home)| {
            let (_, ast) = files.iter().find(|(f, _)| f == home).unwrap_or_else(|| {
                panic!("{home} is not a product file: the engine enum {name} moved")
            });
            let def = ast
                .items
                .iter()
                .find_map(|i| {
                    let matched = i;
                    if let Item::Enum(e) = matched
                        && e.ident == name
                    {
                        Some(e)
                    } else {
                        None
                    }
                })
                .unwrap_or_else(|| panic!("{home} no longer defines `enum {name}`"));
            EngineEnum {
                name: (*name).to_string(),
                variants: def.variants.iter().map(|v| v.ident.to_string()).collect(),
            }
        })
        .collect()
}

/// The engine enums and variants a file brings in scope by name, for resolving a path to an engine variant.
struct Scope<'a> {
    enums: &'a [EngineEnum],
    aliases: HashMap<String, usize>,
    bare: HashMap<String, (usize, String)>,
}

impl<'a> Scope<'a> {
    /// The scope of `ast`: every `use` in it, at any depth, that names an engine enum or a variant of one; read twice so a glob sees an alias declared after it.
    fn of(enums: &'a [EngineEnum], ast: &syn::File) -> Self {
        let mut s = Scope {
            enums,
            aliases: HashMap::new(),
            bare: HashMap::new(),
        };
        Uses(&mut s).visit_file(ast);
        Uses(&mut s).visit_file(ast);
        s
    }

    /// The engine enum `name` stands for, itself or through a `use ... as` alias of this file.
    fn enum_of(&self, name: &str) -> Option<usize> {
        self.aliases
            .get(name)
            .copied()
            .or_else(|| self.enum_named(name))
    }

    /// Records one `use` leaf: `owner` is the engine enum the path before it names, `name` the imported item, `alias` the name it is bound to.
    fn leaf(&mut self, owner: Option<usize>, name: &str, alias: &str) {
        if name == "self" {
            if let Some(i) = owner
                && alias != "self"
            {
                self.aliases.insert(alias.to_string(), i);
            }
        } else if let Some(i) = self.enum_named(name) {
            self.aliases.insert(alias.to_string(), i);
        } else if let Some(i) = owner
            && self.enums[i].variants.iter().any(|v| v == name)
        {
            self.bare.insert(alias.to_string(), (i, name.to_string()));
        }
    }

    /// The engine enum named `name`.
    fn enum_named(&self, name: &str) -> Option<usize> {
        self.enums.iter().position(|e| e.name == name)
    }

    /// The `Enum::Variant` label of variant `variant` of enum `idx`.
    fn label(&self, idx: usize, variant: &str) -> String {
        format!("{}::{variant}", self.enums[idx].name)
    }

    /// Walks one `use` tree.
    fn tree(&mut self, t: &UseTree, prefix: &mut Vec<String>) {
        let owner = prefix.last().and_then(|p| self.enum_of(p));
        match t {
            UseTree::Path(p) => {
                prefix.push(p.ident.to_string());
                self.tree(&p.tree, prefix);
                prefix.pop();
            }
            UseTree::Name(n) => {
                let name = n.ident.to_string();
                self.leaf(owner, &name, &name);
            }
            UseTree::Glob(_) => {
                if let Some(i) = owner {
                    for v in &self.enums[i].variants {
                        self.bare.insert(v.clone(), (i, v.clone()));
                    }
                }
            }
            UseTree::Rename(r) => self.leaf(owner, &r.ident.to_string(), &r.rename.to_string()),
            UseTree::Group(g) => g.items.iter().for_each(|t| self.tree(t, prefix)),
        }
    }

    /// The `Enum::Variant` label when the path `segs` names a variant of an engine enum; `self_enum` is what `Self` stands for.
    fn names_variant(&self, segs: &[String], self_enum: Option<usize>) -> Option<String> {
        match segs {
            [one] => self.bare.get(one).map(|(i, v)| self.label(*i, v)),
            [.., owner, variant] => {
                let idx = if owner == "Self" {
                    self_enum
                } else {
                    self.enum_of(owner)
                };
                idx.filter(|i| self.enums[*i].variants.contains(variant))
                    .map(|i| self.label(i, variant))
            }
            [] => None,
        }
    }
}

/// The `use` items of a file, at any depth, fed to a [`Scope`].
struct Uses<'s, 'a>(&'s mut Scope<'a>);

impl<'ast> Visit<'ast> for Uses<'_, '_> {
    fn visit_item_use(&mut self, i: &'ast syn::ItemUse) {
        self.0.tree(&i.tree, &mut Vec::new());
    }
}

/// The segments of a path as text.
fn segments(p: &syn::Path) -> Vec<String> {
    p.segments.iter().map(|s| s.ident.to_string()).collect()
}

/// The trait names a bound list names.
fn bound_names<'b>(bounds: impl IntoIterator<Item = &'b TypeParamBound>) -> Vec<String> {
    bounds
        .into_iter()
        .filter_map(|b| {
            if let TypeParamBound::Trait(t) = b {
                t.path.segments.last().map(|s| s.ident.to_string())
            } else {
                None
            }
        })
        .collect()
}

/// The name a type goes by in an id: its last path segment, `dyn Trait` for a trait object, `-` for anything else.
fn type_name(t: &Type) -> String {
    {
        let matched = t;
        if let Type::Path(p) = matched {
            p.path
                .segments
                .last()
                .map_or_else(|| "-".to_string(), |s| s.ident.to_string())
        } else if let Type::Reference(r) = matched {
            type_name(&r.elem)
        } else if let Type::Paren(p) = matched {
            type_name(&p.elem)
        } else if let Type::Group(g) = matched {
            type_name(&g.elem)
        } else if let Type::TraitObject(o) = matched {
            format!(
                "dyn {}",
                bound_names(&o.bounds).first().map_or("-", String::as_str)
            )
        } else {
            "-".to_string()
        }
    }
}

/// The trait of an impl as an id names it: its last segment with the types it is generic over.
fn trait_label(p: &syn::Path) -> String {
    let Some(last) = p.segments.last() else {
        return "-".to_string();
    };
    let args = match &last.arguments {
        PathArguments::AngleBracketed(a) => a
            .args
            .iter()
            .filter_map(|g| {
                if let GenericArgument::Type(t) = g {
                    Some(type_name(t))
                } else if let GenericArgument::Lifetime(_) = g {
                    None
                } else {
                    Some("-".to_string())
                }
            })
            .collect::<Vec<_>>(),
        PathArguments::None | PathArguments::Parenthesized(_) => Vec::new(),
    };
    if args.is_empty() {
        last.ident.to_string()
    } else {
        format!("{}<{}>", last.ident, args.join(","))
    }
}

/// Counts the engine variants a pattern names, as `Enum::Variant` labels.
struct PatHits<'s, 'a> {
    scope: &'s Scope<'a>,
    self_enum: Option<usize>,
    hits: Vec<String>,
}

impl<'ast> Visit<'ast> for PatHits<'_, '_> {
    fn visit_expr_path(&mut self, i: &'ast ExprPath) {
        self.hits
            .extend(self.scope.names_variant(&segments(&i.path), self.self_enum));
    }

    fn visit_pat_tuple_struct(&mut self, i: &'ast PatTupleStruct) {
        self.hits
            .extend(self.scope.names_variant(&segments(&i.path), self.self_enum));
        visit::visit_pat_tuple_struct(self, i);
    }

    fn visit_pat_struct(&mut self, i: &'ast PatStruct) {
        self.hits
            .extend(self.scope.names_variant(&segments(&i.path), self.self_enum));
        visit::visit_pat_struct(self, i);
    }

    fn visit_pat_ident(&mut self, i: &'ast PatIdent) {
        if i.subpat.is_none()
            && let Some((idx, v)) = self.scope.bare.get(&i.ident.to_string())
        {
            self.hits.push(self.scope.label(*idx, v));
        }
        visit::visit_pat_ident(self, i);
    }
}

/// The `(expr, pattern, guard)` of a `matches!` body.
fn matches_args(input: syn::parse::ParseStream) -> syn::Result<(Expr, Pat, Option<Expr>)> {
    let e: Expr = input.parse()?;
    input.parse::<Token![,]>()?;
    let p = Pat::parse_multi_with_leading_vert(input)?;
    let guard = if input.parse::<Option<Token![if]>>()?.is_some() {
        Some(input.parse::<Expr>()?)
    } else {
        None
    };
    input.parse::<Option<Token![,]>>()?;
    Ok((e, p, guard))
}

/// A token stream flattened to idents and punctuation, groups bracketed.
fn flatten(ts: proc_macro2::TokenStream, out: &mut Vec<String>) {
    for t in ts {
        match t {
            proc_macro2::TokenTree::Group(g) => {
                out.push("(".to_string());
                flatten(g.stream(), out);
                out.push(")".to_string());
            }
            proc_macro2::TokenTree::Ident(i) => out.push(i.to_string()),
            proc_macro2::TokenTree::Punct(p) => out.push(p.as_char().to_string()),
            proc_macro2::TokenTree::Literal(_) => out.push("#".to_string()),
        }
    }
}

/// The labels once each, in first-seen order, joined by `|`.
fn unique_join(labels: &[String]) -> String {
    let mut seen: Vec<&str> = Vec::new();
    for l in labels {
        if !seen.contains(&l.as_str()) {
            seen.push(l);
        }
    }
    seen.join("|")
}

/// The pattern of a match arm beneath its guard, and the guard.
fn arm_pat(a: &syn::Arm) -> (&Pat, Option<&Expr>) {
    if let Pat::Guard(g) = &a.pat {
        (&g.pat, Some(&g.guard))
    } else {
        (&a.pat, None)
    }
}

/// The tuple patterns an arm pattern is or holds at its top.
fn tuple_cases(p: &Pat) -> Vec<&PatTuple> {
    {
        let matched = p;
        if let Pat::Tuple(t) = matched {
            vec![t]
        } else if let Pat::Or(o) = matched {
            o.cases.iter().flat_map(tuple_cases).collect()
        } else if let Pat::Paren(x) = matched {
            tuple_cases(&x.pat)
        } else {
            Vec::new()
        }
    }
}

/// Reads the engine branches of one file as `file::context: kind detail` ids.
struct Reader<'s, 'a> {
    file: &'s str,
    scope: &'s Scope<'a>,
    self_enums: Vec<Option<usize>>,
    ctx: Vec<String>,
    sites: Vec<String>,
}

impl<'s, 'a> Reader<'s, 'a> {
    /// A reader of `file` over `scope`.
    fn new(file: &'s str, scope: &'s Scope<'a>) -> Self {
        Reader {
            file,
            scope,
            self_enums: Vec::new(),
            ctx: Vec::new(),
            sites: Vec::new(),
        }
    }

    /// What `Self` stands for here.
    fn self_enum(&self) -> Option<usize> {
        self.self_enums.last().copied().flatten()
    }

    /// Runs `f` with `name` pushed on the context: the modules, impl types, traits and functions around a site.
    fn within(&mut self, name: String, f: impl FnOnce(&mut Self)) {
        self.ctx.push(name);
        f(self);
        self.ctx.pop();
    }

    /// Records one site of `kind` with its `detail` in the current context.
    fn push(&mut self, kind: &str, detail: &str) {
        let ctx = if self.ctx.is_empty() {
            "-".to_string()
        } else {
            self.ctx.join("::")
        };
        let tail = if detail.is_empty() {
            String::new()
        } else {
            format!(" {detail}")
        };
        self.sites
            .push(format!("{}::{ctx}: {kind}{tail}", self.file));
    }

    /// The label when the path names an engine variant here.
    fn engine_path(&self, p: &syn::Path) -> Option<String> {
        self.scope.names_variant(&segments(p), self.self_enum())
    }

    /// The labels of the engine variants the pattern names.
    fn pat_hits(&self, p: &Pat) -> Vec<String> {
        let mut h = PatHits {
            scope: self.scope,
            self_enum: self.self_enum(),
            hits: Vec::new(),
        };
        h.visit_pat(p);
        h.hits
    }

    /// The label when the operand is an engine variant, through references, parentheses and derefs.
    fn engine_operand(&self, e: &Expr) -> Option<String> {
        {
            let matched = e;
            if let Expr::Path(p) = matched
                && p.qself.is_none()
            {
                self.engine_path(&p.path)
            } else if let Expr::Reference(r) = matched {
                self.engine_operand(&r.expr)
            } else if let Expr::Paren(p) = matched {
                self.engine_operand(&p.expr)
            } else if let Expr::Group(g) = matched {
                self.engine_operand(&g.expr)
            } else if let Expr::Unary(u) = matched
                && matches!(u.op, UnOp::Deref(_))
            {
                self.engine_operand(&u.expr)
            } else {
                None
            }
        }
    }

    /// The engine variants a macro's raw tokens name, as labels.
    fn token_hits(&self, ts: proc_macro2::TokenStream) -> Vec<String> {
        let mut flat = Vec::new();
        flatten(ts, &mut flat);
        let paths = flat
            .windows(4)
            .filter(|w| w[1] == ":" && w[2] == ":")
            .filter_map(|w| {
                if w[3] == "$" {
                    return self
                        .scope
                        .enum_of(&w[0])
                        .map(|i| format!("{}::$", self.scope.enums[i].name));
                }
                self.scope
                    .names_variant(&[w[0].clone(), w[3].clone()], self.self_enum())
            });
        let bare = flat.iter().enumerate().filter_map(|(k, tok)| {
            let after_path = k > 0 && matches!(flat[k - 1].as_str(), ":" | ".");
            let (i, v) = self.scope.bare.get(tok)?;
            (!after_path).then(|| self.scope.label(*i, v))
        });
        let whole = flat.iter().enumerate().filter_map(|(k, tok)| {
            let i = self.scope.enum_of(tok)?;
            let on_path = flat.get(k + 1).is_some_and(|n| n == ":")
                || (k > 0 && matches!(flat[k - 1].as_str(), ":" | "."));
            (!on_path).then(|| self.scope.enums[i].name.clone())
        });
        paths.chain(bare).chain(whole).collect()
    }

    /// The tuple positions at which any arm names an engine variant.
    fn engine_positions(&self, arms: &[syn::Arm]) -> Vec<usize> {
        let mut at: Vec<usize> = Vec::new();
        for t in arms.iter().flat_map(|a| tuple_cases(arm_pat(a).0)) {
            for (k, e) in t.elems.iter().enumerate() {
                if !self.pat_hits(e).is_empty() && !at.contains(&k) {
                    at.push(k);
                }
            }
        }
        at
    }

    /// Whether the pattern takes every engine value left: a bare `_` or binding, an or-case that does, or a tuple whose engine position does.
    fn engine_wild(&self, p: &Pat, positions: &[usize]) -> bool {
        {
            let matched = p;
            if let Pat::Wild(_) = matched {
                true
            } else if let Pat::Ident(i) = matched {
                match &i.subpat {
                    Some((_, sub)) => self.engine_wild(sub, positions),
                    None => !self.scope.bare.contains_key(&i.ident.to_string()),
                }
            } else if let Pat::Or(o) = matched {
                o.cases.iter().any(|c| self.engine_wild(c, positions))
            } else if let Pat::Paren(x) = matched {
                self.engine_wild(&x.pat, positions)
            } else if let Pat::Reference(x) = matched {
                self.engine_wild(&x.pat, positions)
            } else if let Pat::Tuple(t) = matched {
                positions.iter().any(|k| {
                    t.elems
                        .iter()
                        .nth(*k)
                        .is_some_and(|e| self.engine_wild(e, &[]))
                })
            } else {
                false
            }
        }
    }
}

impl<'ast> Visit<'ast> for Reader<'_, '_> {
    fn visit_item_mod(&mut self, i: &'ast syn::ItemMod) {
        self.within(i.ident.to_string(), |r| visit::visit_item_mod(r, i));
    }

    fn visit_item_trait(&mut self, i: &'ast ItemTrait) {
        self.within(i.ident.to_string(), |r| visit::visit_item_trait(r, i));
    }

    fn visit_item_fn(&mut self, i: &'ast syn::ItemFn) {
        self.within(i.sig.ident.to_string(), |r| visit::visit_item_fn(r, i));
    }

    fn visit_impl_item_fn(&mut self, i: &'ast syn::ImplItemFn) {
        self.within(i.sig.ident.to_string(), |r| {
            visit::visit_impl_item_fn(r, i);
        });
    }

    fn visit_trait_item_fn(&mut self, i: &'ast syn::TraitItemFn) {
        self.within(i.sig.ident.to_string(), |r| {
            visit::visit_trait_item_fn(r, i);
        });
    }

    fn visit_item_const(&mut self, i: &'ast syn::ItemConst) {
        self.within(i.ident.to_string(), |r| visit::visit_item_const(r, i));
    }

    fn visit_item_macro(&mut self, i: &'ast ItemMacro) {
        match &i.ident {
            Some(name) => self.within(name.to_string(), |r| visit::visit_item_macro(r, i)),
            None => visit::visit_item_macro(self, i),
        }
    }

    fn visit_item_static(&mut self, i: &'ast syn::ItemStatic) {
        self.within(i.ident.to_string(), |r| visit::visit_item_static(r, i));
    }

    fn visit_impl_item_const(&mut self, i: &'ast syn::ImplItemConst) {
        self.within(i.ident.to_string(), |r| {
            visit::visit_impl_item_const(r, i);
        });
    }

    fn visit_item_impl(&mut self, i: &'ast ItemImpl) {
        let owner = {
            let matched = &*i.self_ty;
            if let Type::Path(p) = matched {
                p.path
                    .segments
                    .last()
                    .and_then(|s| self.scope.enum_of(&s.ident.to_string()))
            } else {
                None
            }
        };
        let ty = type_name(&i.self_ty);
        let label = match &i.trait_ {
            Some((path, _)) => format!("{ty} as {}", trait_label(path)),
            None => ty,
        };
        self.self_enums.push(owner);
        self.within(label, |r| visit::visit_item_impl(r, i));
        self.self_enums.pop();
    }

    fn visit_expr_match(&mut self, i: &'ast ExprMatch) {
        self.visit_expr(&i.expr);
        let hits: Vec<Vec<String>> = i.arms.iter().map(|a| self.pat_hits(arm_pat(a).0)).collect();
        let positions = self.engine_positions(&i.arms);
        let mut enums: Vec<String> = hits
            .iter()
            .flatten()
            .filter_map(|h| h.split("::").next().map(String::from))
            .collect();
        enums.sort();
        enums.dedup();
        for (arm, h) in i.arms.iter().zip(&hits) {
            if !h.is_empty() {
                self.push("arm", &unique_join(h));
            }
            let (pat, guard) = arm_pat(arm);
            if !enums.is_empty() && self.engine_wild(pat, &positions) {
                self.push("wildcard", &enums.join("|"));
            }
            if let Some(g) = guard {
                self.visit_expr(g);
            }
            self.visit_expr(&arm.body);
        }
    }

    fn visit_expr_binary(&mut self, i: &'ast ExprBinary) {
        if matches!(i.op, BinOp::Eq(_) | BinOp::Ne(_)) {
            let (l, r) = (self.engine_operand(&i.left), self.engine_operand(&i.right));
            if l.is_some() || r.is_some() {
                let named: Vec<String> = [l.clone(), r.clone()].into_iter().flatten().collect();
                self.push("compare", &unique_join(&named));
            }
            if l.is_none() {
                self.visit_expr(&i.left);
            }
            if r.is_none() {
                self.visit_expr(&i.right);
            }
            return;
        }
        visit::visit_expr_binary(self, i);
    }

    fn visit_expr_let(&mut self, i: &'ast ExprLet) {
        let h = self.pat_hits(&i.pat);
        if !h.is_empty() {
            self.push("compare", &unique_join(&h));
        }
        self.visit_expr(&i.expr);
    }

    fn visit_local(&mut self, i: &'ast Local) {
        let h = self.pat_hits(&i.pat);
        if !h.is_empty() {
            self.push("compare", &unique_join(&h));
        }
        if let Some(init) = &i.init {
            self.visit_expr(&init.expr);
            if let Some((_, d)) = &init.diverge {
                self.visit_expr(d);
            }
        }
    }

    fn visit_expr_path(&mut self, i: &'ast ExprPath) {
        if i.qself.is_none() {
            let segs = segments(&i.path);
            if let Some(l) = self.engine_path(&i.path) {
                self.push("arg", &l);
            } else if let [one] = segs.as_slice()
                && let Some(k) = self.scope.enum_of(one)
            {
                self.push("arg", &self.scope.enums[k].name.clone());
            }
        }
        visit::visit_expr_path(self, i);
    }

    fn visit_expr_struct(&mut self, i: &'ast ExprStruct) {
        if let Some(l) = self.engine_path(&i.path) {
            self.push("arg", &l);
        }
        visit::visit_expr_struct(self, i);
    }

    fn visit_macro(&mut self, m: &'ast Macro) {
        let name = m
            .path
            .segments
            .last()
            .map(|s| s.ident.to_string())
            .unwrap_or_default();
        if name == "matches" {
            if let Ok((e, p, guard)) = m.parse_body_with(matches_args) {
                let h = self.pat_hits(&p);
                if !h.is_empty() {
                    self.push("compare", &unique_join(&h));
                }
                self.visit_expr(&e);
                if let Some(g) = &guard {
                    self.visit_expr(g);
                }
            } else {
                let h = self.token_hits(m.tokens.clone());
                if !h.is_empty() {
                    self.push("compare", &unique_join(&h));
                }
            }
        } else if let Ok(args) = m.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated)
        {
            args.iter().for_each(|a| self.visit_expr(a));
        } else {
            for l in self.token_hits(m.tokens.clone()) {
                self.push("arg", &l);
            }
        }
    }
}

/// The engine-branch ids of one parsed file, before numbering.
fn read_engine_sites(file: &str, ast: &syn::File, enums: &[EngineEnum]) -> Vec<String> {
    let scope = Scope::of(enums, ast);
    let mut r = Reader::new(file, &scope);
    r.visit_file(ast);
    r.sites
}

/// The directories of the per-engine source modules, read from the variants of the dispatch enum: in `rivet-source` or in the engine crate (`rivet-source-<engine>`) that holds it.
fn engine_dirs(enums: &[EngineEnum]) -> Vec<String> {
    let repo = super::nonvacuity::repo_root();
    let mut crates: Vec<String> = std::fs::read_dir(repo.join("crates"))
        .expect("read crates/")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|c| c == "rivet-source" || c.starts_with("rivet-source-"))
        .collect();
    crates.sort();
    enums
        .iter()
        .filter(|e| e.name == ENGINE_ENUM_OF_DIRS)
        .flat_map(|e| e.variants.iter())
        .map(|v| {
            let dir = |c: &String| format!("crates/{c}/src/source/{}/", v.to_lowercase());
            crates
                .iter()
                .map(dir)
                .find(|d| repo.join(d).is_dir())
                .unwrap_or_else(|| dir(&"rivet-source".to_string()))
        })
        .collect()
}

/// Every engine branch of shared product code, numbered.
fn engine_branch_sites(files: &[(String, syn::File)], enums: &[EngineEnum]) -> Vec<String> {
    let dirs = engine_dirs(enums);
    number(
        files
            .iter()
            .filter(|(f, _)| {
                !ENGINE_INTERFACE_HOMES.contains(&f.as_str())
                    && !dirs.iter().any(|d| f.starts_with(d))
            })
            .flat_map(|(f, ast)| read_engine_sites(f, ast, enums))
            .collect(),
    )
}

/// A trait definition: its supertraits (also those a `where Self: X` clause names), the trait objects its methods hand out, its default-bodied methods and whether it holds a macro item.
struct TraitDef {
    file: String,
    name: String,
    supers: Vec<String>,
    lends: Vec<String>,
    defaults: Vec<String>,
    macros: bool,
}

/// An impl that adds methods to every implementor of a trait: `impl dyn Trait`, `impl<T: Trait> X for T`, or either one behind `Box`, `Arc`, `Rc`, `Pin` or a reference.
struct Extension {
    file: String,
    label: String,
    bounds: Vec<String>,
    implements: Option<String>,
    methods: Vec<String>,
    macros: bool,
}

/// The traits of the ledgered family, every trait `src/` defines, and the first path segments that lead into `src/`.
struct TraitSets {
    family: BTreeSet<String>,
    all: BTreeSet<String>,
    roots: BTreeSet<String>,
}

/// Every trait definition and extension impl of `src/`, at any depth.
struct Shapes {
    traits: Vec<TraitDef>,
    extensions: Vec<Extension>,
    modules: Vec<String>,
}

/// Collects the trait definitions and extension impls of one file.
struct ShapeReader<'s> {
    file: &'s str,
    into: &'s mut Shapes,
}

/// The trait bounds a generic parameter carries, in its list and in the where clause.
fn param_bounds(i: &ItemImpl, param: &str) -> Vec<String> {
    let mut out = Vec::new();
    for p in &i.generics.params {
        if let GenericParam::Type(t) = p
            && t.ident == param
        {
            out.extend(bound_names(&t.bounds));
        }
    }
    if let Some(w) = &i.generics.where_clause {
        for pred in &w.predicates {
            if let WherePredicate::Type(t) = pred
                && type_name(&t.bounded_ty) == param
            {
                out.extend(bound_names(&t.bounds));
            }
        }
    }
    out
}

/// The types a pointer path (`Box`, `Arc`, `Rc`, `Pin`) points at.
fn pointee(p: &syn::Path) -> Option<Vec<&Type>> {
    let last = p.segments.last()?;
    if !matches!(
        last.ident.to_string().as_str(),
        "Box" | "Arc" | "Rc" | "Pin"
    ) {
        return None;
    }
    match &last.arguments {
        PathArguments::AngleBracketed(a) => Some(
            a.args
                .iter()
                .filter_map(|g| {
                    if let GenericArgument::Type(t) = g {
                        Some(t)
                    } else {
                        None
                    }
                })
                .collect(),
        ),
        PathArguments::None | PathArguments::Parenthesized(_) => None,
    }
}

/// The bounds of the trait object a self type is, itself or behind `Box`, `Arc`, `Rc`, `Pin` or a reference.
fn dyn_bounds(t: &Type) -> Option<Vec<String>> {
    {
        let matched = t;
        if let Type::TraitObject(o) = matched {
            Some(bound_names(&o.bounds))
        } else if let Type::Reference(r) = matched {
            dyn_bounds(&r.elem)
        } else if let Type::Paren(p) = matched {
            dyn_bounds(&p.elem)
        } else if let Type::Group(g) = matched {
            dyn_bounds(&g.elem)
        } else if let Type::Path(p) = matched
            && p.qself.is_none()
        {
            pointee(&p.path)?.iter().find_map(|t| dyn_bounds(t))
        } else {
            None
        }
    }
}

/// The names of the type parameters a self type is made of: `T`, `&T`, `Box<T>`.
fn self_params(t: &Type, out: &mut Vec<String>) {
    {
        let matched = t;
        if let Type::Reference(r) = matched {
            self_params(&r.elem, out)
        } else if let Type::Paren(p) = matched {
            self_params(&p.elem, out)
        } else if let Type::Group(g) = matched {
            self_params(&g.elem, out)
        } else if let Type::Path(p) = matched
            && p.qself.is_none()
        {
            match pointee(&p.path) {
                Some(inner) => inner.into_iter().for_each(|t| self_params(t, out)),
                None => out.push(type_name(t)),
            }
        }
    }
}

/// The traits a `where Self: X` clause of a trait names.
fn self_bounds(g: &syn::Generics) -> Vec<String> {
    g.where_clause
        .iter()
        .flat_map(|w| w.predicates.iter())
        .filter_map(|p| {
            if let WherePredicate::Type(t) = p
                && type_name(&t.bounded_ty) == "Self"
            {
                Some(bound_names(&t.bounds))
            } else {
                None
            }
        })
        .flatten()
        .collect()
}

impl<'ast> Visit<'ast> for ShapeReader<'_> {
    fn visit_item_mod(&mut self, i: &'ast syn::ItemMod) {
        self.into.modules.push(i.ident.to_string());
        visit::visit_item_mod(self, i);
    }

    fn visit_item_trait(&mut self, i: &'ast ItemTrait) {
        self.into.traits.push(TraitDef {
            file: self.file.to_string(),
            name: i.ident.to_string(),
            supers: bound_names(&i.supertraits)
                .into_iter()
                .chain(self_bounds(&i.generics))
                .collect(),
            lends: i
                .items
                .iter()
                .filter_map(|it| {
                    if let TraitItem::Fn(f) = it
                        && let syn::ReturnType::Type(_, t) = &f.sig.output
                    {
                        dyn_bounds(t)
                    } else {
                        None
                    }
                })
                .flatten()
                .collect(),
            defaults: i
                .items
                .iter()
                .filter_map(|it| {
                    if let TraitItem::Fn(f) = it
                        && f.default.is_some()
                    {
                        Some(f.sig.ident.to_string())
                    } else {
                        None
                    }
                })
                .collect(),
            macros: i.items.iter().any(|it| matches!(it, TraitItem::Macro(_))),
        });
        visit::visit_item_trait(self, i);
    }

    fn visit_item_impl(&mut self, i: &'ast ItemImpl) {
        let (label, bounds) = match dyn_bounds(&i.self_ty) {
            Some(b) => ("dyn", b),
            None => {
                let mut params = Vec::new();
                self_params(&i.self_ty, &mut params);
                (
                    "blanket",
                    params.iter().flat_map(|p| param_bounds(i, p)).collect(),
                )
            }
        };
        if !bounds.is_empty() {
            self.into.extensions.push(Extension {
                file: self.file.to_string(),
                label: label.to_string(),
                bounds,
                implements: i
                    .trait_
                    .as_ref()
                    .and_then(|(p, _)| p.segments.last().map(|s| s.ident.to_string())),
                methods: i
                    .items
                    .iter()
                    .filter_map(|it| {
                        if let ImplItem::Fn(f) = it {
                            Some(f.sig.ident.to_string())
                        } else {
                            None
                        }
                    })
                    .collect(),
                macros: i.items.iter().any(|it| matches!(it, ImplItem::Macro(_))),
            });
        }
        visit::visit_item_impl(self, i);
    }
}

impl Shapes {
    /// The trait definitions and extension impls of every file.
    fn read(files: &[(String, syn::File)]) -> Self {
        let mut s = Shapes {
            traits: Vec::new(),
            extensions: Vec::new(),
            modules: Vec::new(),
        };
        for (f, ast) in files {
            ShapeReader {
                file: f,
                into: &mut s,
            }
            .visit_file(ast);
        }
        s
    }

    /// The trait sets the evasion reader checks names against.
    fn sets(&self) -> TraitSets {
        TraitSets {
            family: self.family(),
            all: self.traits.iter().map(|t| t.name.clone()).collect(),
            roots: ["crate", "self", "super"]
                .map(String::from)
                .into_iter()
                .chain(self.modules.iter().cloned())
                .collect(),
        }
    }

    /// The ledgered traits and every product trait that is a supertrait or a subtrait of one, or a trait object a member hands out, transitively.
    fn family(&self) -> BTreeSet<String> {
        let mut family: BTreeSet<String> =
            LEDGERED_TRAITS.iter().map(|s| (*s).to_string()).collect();
        loop {
            let before = family.len();
            for t in &self.traits {
                if family.contains(&t.name) {
                    family.extend(
                        t.lends
                            .iter()
                            .filter(|l| self.traits.iter().any(|o| &o.name == *l))
                            .cloned(),
                    );
                }
                if t.supers.iter().any(|s| family.contains(s)) {
                    family.insert(t.name.clone());
                }
                if family.contains(&t.name) {
                    family.extend(
                        t.supers
                            .iter()
                            .filter(|s| self.traits.iter().any(|o| &o.name == *s))
                            .cloned(),
                    );
                }
            }
            if family.len() == before {
                return family;
            }
        }
    }

    /// The default-bodied methods of trait `name` and of its supertraits, as (trait, method).
    fn inherited_defaults(&self, name: &str) -> Vec<(String, String)> {
        let mut seen = vec![name.to_string()];
        let mut at = 0;
        while at < seen.len() {
            let current = seen[at].clone();
            for t in self.traits.iter().filter(|t| t.name == current) {
                for s in &t.supers {
                    if !seen.contains(s) {
                        seen.push(s.clone());
                    }
                }
            }
            at += 1;
        }
        self.traits
            .iter()
            .filter(|t| seen.contains(&t.name))
            .flat_map(|t| t.defaults.iter().map(|m| (t.name.clone(), m.clone())))
            .collect()
    }

    /// The default-bodied methods of the ledgered traits and their supertraits and subtraits, every method an extension impl adds to them, and every default an extension takes from the trait it implements.
    fn default_sites(&self) -> Result<Vec<String>, String> {
        for name in LEDGERED_TRAITS {
            let n = self.traits.iter().filter(|t| t.name == *name).count();
            if n != 1 {
                return Err(format!(
                    "trait {name} is defined {n} times in src/ at any depth: the ledger reads one"
                ));
            }
        }
        let family = self.family();
        if let Some(t) = self
            .traits
            .iter()
            .find(|t| t.macros && family.contains(&t.name))
        {
            return Err(format!(
                "trait {} in {} holds a macro item: the ledger cannot read the methods it adds",
                t.name, t.file
            ));
        }
        let mut sites: Vec<String> = self
            .traits
            .iter()
            .filter(|t| family.contains(&t.name))
            .flat_map(|t| {
                t.defaults
                    .iter()
                    .map(|m| format!("{}::{}::{m}: default", t.file, t.name))
            })
            .collect();
        for e in &self.extensions {
            let Some(b) = e.bounds.iter().find(|b| family.contains(*b)) else {
                continue;
            };
            if e.macros {
                return Err(format!(
                    "an extension of {b} in {} holds a macro item: the ledger cannot read the methods it adds",
                    e.file
                ));
            }
            let via = e
                .implements
                .as_ref()
                .map_or(String::new(), |t| format!(" as {t}"));
            sites.extend(
                e.methods
                    .iter()
                    .map(|m| format!("{}::{} {b}{via}::{m}: extension", e.file, e.label)),
            );
            if let Some(t) = e.implements.as_ref().filter(|t| !family.contains(*t)) {
                sites.extend(
                    self.inherited_defaults(t)
                        .into_iter()
                        .filter(|(_, m)| !e.methods.contains(m))
                        .map(|(s, m)| {
                            format!(
                                "{}::{} {b}::{t}: extension default {s}::{m}",
                                e.file, e.label
                            )
                        }),
                );
            }
        }
        Ok(number(sites))
    }
}

/// Finds the shapes that name an engine enum without its own name, which the reader cannot resolve.
struct Evasions<'s> {
    file: &'s str,
    enums: &'s [EngineEnum],
    traits: &'s TraitSets,
    in_fn: usize,
    impl_self: Option<String>,
    found: Vec<String>,
}

/// Whether a type holds a trait object or `impl` of a trait of the ledgered family.
struct NamesFamily<'f> {
    family: &'f BTreeSet<String>,
    found: bool,
}

impl<'ast> Visit<'ast> for NamesFamily<'_> {
    fn visit_type_trait_object(&mut self, i: &'ast syn::TypeTraitObject) {
        self.found |= bound_names(&i.bounds)
            .iter()
            .any(|b| self.family.contains(b));
        visit::visit_type_trait_object(self, i);
    }

    fn visit_type_impl_trait(&mut self, i: &'ast syn::TypeImplTrait) {
        self.found |= bound_names(&i.bounds)
            .iter()
            .any(|b| self.family.contains(b));
        visit::visit_type_impl_trait(self, i);
    }
}

/// Whether a type mentions an engine enum by name.
struct NamesEnum<'e> {
    enums: &'e [EngineEnum],
    found: bool,
}

impl<'ast> Visit<'ast> for NamesEnum<'_> {
    fn visit_path_segment(&mut self, s: &'ast syn::PathSegment) {
        if self.enums.iter().any(|e| s.ident == e.name) {
            self.found = true;
        }
        visit::visit_path_segment(self, s);
    }
}

impl Evasions<'_> {
    /// Whether `t` mentions an engine enum.
    fn names_enum(&self, t: &Type) -> bool {
        let mut n = NamesEnum {
            enums: self.enums,
            found: false,
        };
        n.visit_type(t);
        n.found
    }

    /// Whether `t` holds a trait object of the ledgered family.
    fn names_family(&self, t: &Type) -> bool {
        let mut n = NamesFamily {
            family: &self.traits.family,
            found: false,
        };
        n.visit_type(t);
        n.found
    }

    /// Whether `i` is `ALL`, the array of every engine, in the inherent impl of the dispatch enum itself: the one const that names the engine axis.
    fn is_engine_axis(&self, i: &syn::ImplItemConst) -> bool {
        let Type::Array(a) = &i.ty else { return false };
        let Type::Path(elem) = &*a.elem else {
            return false;
        };
        i.ident == "ALL"
            && self.impl_self.as_deref() == Some(ENGINE_ENUM_OF_DIRS)
            && elem.path.is_ident(ENGINE_ENUM_OF_DIRS)
    }

    /// Records one refusal.
    fn refuse(&mut self, what: &str, name: &str) {
        self.found.push(format!("{}: {what} `{name}`", self.file));
    }

    /// Walks one `use` tree; a variant, glob or rename of an engine enum is refused at module level, where a child module in another file sees it, and read within the file inside a function.
    fn use_tree(&mut self, t: &UseTree, prefix: &mut Vec<String>) {
        let module_level = self.in_fn == 0;
        let owner = prefix
            .last()
            .is_some_and(|p| self.enums.iter().any(|e| &e.name == p));
        match t {
            UseTree::Path(p) => {
                prefix.push(p.ident.to_string());
                self.use_tree(&p.tree, prefix);
                prefix.pop();
            }
            UseTree::Name(n) if owner && module_level => {
                self.refuse(
                    "imports a variant of an engine enum at module level:",
                    &n.ident.to_string(),
                );
            }
            UseTree::Glob(_) if owner && module_level => {
                self.refuse(
                    "imports the variants of an engine enum at module level:",
                    "*",
                );
            }
            UseTree::Rename(r) if r.rename != "_" => {
                let name = match r.ident.to_string().as_str() {
                    "self" => prefix.last().cloned().unwrap_or_default(),
                    other => other.to_string(),
                };
                let local = prefix.first().is_none_or(|p| self.traits.roots.contains(p));
                if local && self.traits.all.contains(&name) {
                    self.refuse("renames a trait defined in src/:", &name);
                } else if module_level && (owner || self.enums.iter().any(|e| e.name == name)) {
                    self.refuse("renames an engine enum or variant at module level:", &name);
                }
            }
            UseTree::Group(g) => g.items.iter().for_each(|t| self.use_tree(t, prefix)),
            UseTree::Name(_) | UseTree::Glob(_) | UseTree::Rename(_) => {}
        }
    }
}

impl<'ast> Visit<'ast> for Evasions<'_> {
    fn visit_item_use(&mut self, i: &'ast syn::ItemUse) {
        self.use_tree(&i.tree, &mut Vec::new());
    }

    fn visit_item_fn(&mut self, i: &'ast syn::ItemFn) {
        self.in_fn += 1;
        visit::visit_item_fn(self, i);
        self.in_fn -= 1;
    }

    fn visit_impl_item_fn(&mut self, i: &'ast syn::ImplItemFn) {
        self.in_fn += 1;
        visit::visit_impl_item_fn(self, i);
        self.in_fn -= 1;
    }

    fn visit_trait_item_fn(&mut self, i: &'ast syn::TraitItemFn) {
        self.in_fn += 1;
        visit::visit_trait_item_fn(self, i);
        self.in_fn -= 1;
    }

    fn visit_item_mod(&mut self, i: &'ast syn::ItemMod) {
        if i.attrs.iter().any(|a| a.path().is_ident("path")) {
            self.refuse("module with a #[path] attribute:", &i.ident.to_string());
        }
        visit::visit_item_mod(self, i);
    }

    fn visit_macro(&mut self, m: &'ast Macro) {
        if m.path.segments.last().is_some_and(|s| s.ident == "include") {
            self.refuse("include! of a source file:", "include!");
        }
        visit::visit_macro(self, m);
    }

    fn visit_item_type(&mut self, i: &'ast syn::ItemType) {
        if self.names_enum(&i.ty) {
            self.refuse("type alias of an engine enum:", &i.ident.to_string());
        }
        if self.names_family(&i.ty) {
            self.refuse(
                "type alias of a ledgered-family trait object:",
                &i.ident.to_string(),
            );
        }
    }

    fn visit_impl_item_type(&mut self, i: &'ast syn::ImplItemType) {
        if self.names_enum(&i.ty) {
            self.refuse("associated type of an engine enum:", &i.ident.to_string());
        }
        if self.names_family(&i.ty) {
            self.refuse(
                "associated type of a ledgered-family trait object:",
                &i.ident.to_string(),
            );
        }
    }

    fn visit_item_const(&mut self, i: &'ast syn::ItemConst) {
        if self.names_enum(&i.ty) {
            self.refuse("const of an engine enum type:", &i.ident.to_string());
        }
        visit::visit_item_const(self, i);
    }

    fn visit_item_static(&mut self, i: &'ast syn::ItemStatic) {
        if self.names_enum(&i.ty) {
            self.refuse("static of an engine enum type:", &i.ident.to_string());
        }
        visit::visit_item_static(self, i);
    }

    fn visit_item_impl(&mut self, i: &'ast syn::ItemImpl) {
        let outer = self.impl_self.take();
        self.impl_self = match (&*i.self_ty, &i.trait_) {
            (Type::Path(p), None) => p.path.get_ident().map(ToString::to_string),
            _ => None,
        };
        visit::visit_item_impl(self, i);
        self.impl_self = outer;
    }

    fn visit_impl_item_const(&mut self, i: &'ast syn::ImplItemConst) {
        if self.names_enum(&i.ty) && !self.is_engine_axis(i) {
            self.refuse(
                "associated const of an engine enum type:",
                &i.ident.to_string(),
            );
        }
        visit::visit_impl_item_const(self, i);
    }

    fn visit_trait_item_const(&mut self, i: &'ast syn::TraitItemConst) {
        if self.names_enum(&i.ty) {
            self.refuse("trait const of an engine enum type:", &i.ident.to_string());
        }
        visit::visit_trait_item_const(self, i);
    }

    fn visit_expr_path(&mut self, i: &'ast ExprPath) {
        if let Some(q) = &i.qself
            && q.as_token.is_none()
            && self.names_enum(&q.ty)
        {
            self.refuse("qualified path of an engine enum:", "<Enum>::");
        }
        visit::visit_expr_path(self, i);
    }
}

/// The refusals of one parsed file.
fn read_evasions(
    file: &str,
    ast: &syn::File,
    enums: &[EngineEnum],
    traits: &TraitSets,
) -> Vec<String> {
    let mut e = Evasions {
        file,
        enums,
        traits,
        in_fn: 0,
        impl_self: None,
        found: Vec::new(),
    };
    e.visit_file(ast);
    e.found
}

/// Whether at least two variants name or start with the name of an engine.
fn names_engines(variants: &[String], engines: &[String]) -> bool {
    variants
        .iter()
        .filter(|v| {
            let v = v.to_lowercase();
            engines.iter().any(|e| v.starts_with(&e.to_lowercase()))
        })
        .count()
        >= 2
}

/// Counts the definitions of each name and the enums that look like engine enums.
struct Definitions {
    names: HashMap<String, usize>,
    engines: Vec<String>,
    engine_like: Vec<String>,
}

impl Definitions {
    /// Counts one defined type name.
    fn count(&mut self, name: &syn::Ident) {
        *self.names.entry(name.to_string()).or_insert(0) += 1;
    }
}

impl<'ast> Visit<'ast> for Definitions {
    fn visit_item_enum(&mut self, i: &'ast ItemEnum) {
        self.count(&i.ident);
        let vs: Vec<String> = i.variants.iter().map(|v| v.ident.to_string()).collect();
        if names_engines(&vs, &self.engines) {
            self.engine_like.push(i.ident.to_string());
        }
        visit::visit_item_enum(self, i);
    }

    fn visit_item_struct(&mut self, i: &'ast syn::ItemStruct) {
        self.count(&i.ident);
    }

    fn visit_item_trait(&mut self, i: &'ast ItemTrait) {
        self.count(&i.ident);
    }

    fn visit_item_type(&mut self, i: &'ast syn::ItemType) {
        self.count(&i.ident);
    }
}

/// The engine enum names not defined exactly once in `files`, and the engine-like enums not listed.
fn enum_drift(files: &[(String, syn::File)], enums: &[EngineEnum]) -> Vec<String> {
    let engines: Vec<String> = enums
        .iter()
        .filter(|e| e.name == ENGINE_ENUM_OF_DIRS)
        .flat_map(|e| e.variants.clone())
        .collect();
    let mut d = Definitions {
        names: HashMap::new(),
        engines,
        engine_like: Vec::new(),
    };
    files.iter().for_each(|(_, ast)| d.visit_file(ast));
    let mut drift: Vec<String> = ENGINE_ENUMS
        .iter()
        .filter(|(n, _)| d.names.get(*n) != Some(&1))
        .map(|(n, _)| {
            format!("`{n}` must be defined once in src/: the reader resolves paths by this name")
        })
        .collect();
    let unlisted: Vec<&String> = d
        .engine_like
        .iter()
        .filter(|n| !ENGINE_ENUMS.iter().any(|(l, _)| l == n))
        .collect();
    if !unlisted.is_empty() {
        drift.push(format!(
            "enum(s) {unlisted:?} have two or more variants named like a SourceType variant: add them to ENGINE_ENUMS"
        ));
    }
    drift
}

#[test]
fn engine_branches_are_each_listed() {
    let sources = product_sources();
    let enums = engine_enums_of(&sources);
    let dirs = engine_dirs(&enums);
    let shared = parse_where(&sources, |f| {
        !ENGINE_INTERFACE_HOMES.contains(&f) && !dirs.iter().any(|d| f.starts_with(d))
    });
    hold(
        "engine-branches",
        &engine_branch_sites(&shared, &enums),
        REMEDY_ENGINE,
    );
}

#[test]
fn source_trait_defaults_are_each_listed() {
    let sources = product_sources();
    engine_enums_of(&sources);
    match Shapes::read(&parse_all(&sources)).default_sites() {
        Ok(sites) => hold("source-trait-defaults", &sites, REMEDY_DEFAULTS),
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn the_engine_enums_are_the_listed_ones_and_their_names_are_unique() {
    let sources = product_sources();
    let enums = engine_enums_of(&sources);
    let drift = enum_drift(&parse_all(&sources), &enums);
    assert_eq!(drift, Vec::<String>::new(), "engine enums drift");
}

#[test]
fn every_per_engine_directory_exists_and_holds_product_files() {
    let sources = product_sources();
    let missing: Vec<String> = engine_dirs(&engine_enums_of(&sources))
        .into_iter()
        .filter(|dir| !sources.iter().any(|(f, _)| f.starts_with(dir)))
        .collect();
    assert_eq!(
        missing,
        Vec::<String>::new(),
        "these hold no product file: the shared-code filter reads the wrong path"
    );
}

#[test]
fn no_engine_enum_is_named_through_an_alias_rename_re_export_const_or_qualified_path() {
    let sources = product_sources();
    let enums = engine_enums_of(&sources);
    let files = parse_all(&sources);
    let traits = Shapes::read(&files).sets();
    let found: Vec<String> = files
        .iter()
        .flat_map(|(f, ast)| read_evasions(f, ast, &enums, &traits))
        .collect();
    assert_eq!(found, Vec::<String>::new(), "{REMEDY_EVASION}");
}

/// A source with every shape the reader must count and every near miss it must not.
const READER_CODE: &str = r##"
use crate::config::SourceType::*;
fn cmp(t: SourceType) -> bool { t == SourceType::Mysql }
fn ne(t: SourceType) -> bool { SourceType::Mysql != t }
fn arms(t: SourceType) -> u8 { match t { SourceType::Mysql => 1, SourceType::Postgres | SourceType::Mssql => 2, _ => 3 } }
fn mat(t: SourceType) -> bool { matches!(t, SourceType::Mysql | SourceType::Postgres) }
fn arg() { run(SourceType::Mssql); }
fn lit() {
    // SourceType::Mysql in a comment
    let s = "SourceType::Mysql in a string";
    /* SourceType::Postgres in a block comment */
    let r = r#"SourceType::Mssql in a raw string"#;
    let _ = (s, r);
}
#[cfg(test)]
mod tests { fn t() { let _ = SourceType::Mysql == SourceType::Mysql; } }
#[cfg(test)]
fn only_test(t: SourceType) -> bool { t == SourceType::Mysql }
fn plain(t: u8) -> u8 { match t { 1 => 2, _ => 3 } }
fn other(x: Other) -> bool { x == Other::Mysql }
fn conv(t: SourceType) -> bool { if let SourceType::Mssql = t { true } else { false } }
impl SourceType {
    fn is(&self) -> bool { matches!(self, Self::Mysql) }
    fn m(&self) -> u8 { match self { Self::Mysql => 1, other => 2 } }
}
fn bare(t: SourceType) -> u8 { match t { Mysql => 1, _ => 2 } }
fn tup(t: SourceType, n: u8) -> u8 { match (t, n) { (SourceType::Mysql, _) => 1, (_, _) => 2 } }
fn tail(t: SourceType, n: u8) -> u8 { match (n, t) { (1, SourceType::Mysql) => 1, (2, _) => 2, _ => 3 } }
fn orw(t: SourceType) -> u8 { match t { SourceType::Mongo | _ => 1 } }
fn grd(t: SourceType, c: bool) -> u8 { match t { SourceType::Mysql if c => 1, x if x == SourceType::Mongo => 2, _ => 3 } }
fn cfg_arm(t: SourceType) -> u8 { match t { #[cfg(test)] SourceType::Mysql => 1, _ => 2 } }
fn le(o: SourceType) -> u8 { let SourceType::Postgres = o else { return 0; }; 1 }
mod inner { fn deep(t: SourceType) -> bool { t == SourceType::Mysql } }
fn mac(t: u8) -> Vec<u8> { vec![match t { Mysql => 1, _ => 2 }; 2] }
const K: u8 = match D { SourceType::Mysql => 1, _ => 2 };
macro_rules! spl { ($v:ident) => { SourceType::$v }; }
fn whole() { pick!(SourceType); }
fn alias_self(x: SourceType) -> bool { use crate::config::SourceType::{self as S}; S::Mysql == x }
impl Display for SourceType { fn fmt(&self) -> bool { matches!(self, Self::Mysql) } }
impl From<SourceType> for Other { fn from(t: SourceType) -> bool { t == SourceType::Mysql } }
"##;

#[test]
fn the_reader_counts_engine_branches_and_not_comments_strings_or_test_code() {
    let enums = vec![EngineEnum {
        name: "SourceType".to_string(),
        variants: ["Mysql", "Postgres", "Mssql", "Mongo"]
            .map(String::from)
            .to_vec(),
    }];
    let ast = parse_product("x.rs", READER_CODE);
    let got = read_engine_sites("x.rs", &ast, &enums);
    let want: Vec<String> = [
        "cmp: compare SourceType::Mysql",
        "ne: compare SourceType::Mysql",
        "arms: arm SourceType::Mysql",
        "arms: arm SourceType::Postgres|SourceType::Mssql",
        "arms: wildcard SourceType",
        "mat: compare SourceType::Mysql|SourceType::Postgres",
        "arg: arg SourceType::Mssql",
        "conv: compare SourceType::Mssql",
        "SourceType::is: compare SourceType::Mysql",
        "SourceType::m: arm SourceType::Mysql",
        "SourceType::m: wildcard SourceType",
        "bare: arm SourceType::Mysql",
        "bare: wildcard SourceType",
        "tup: arm SourceType::Mysql",
        "tup: wildcard SourceType",
        "tail: arm SourceType::Mysql",
        "tail: wildcard SourceType",
        "tail: wildcard SourceType",
        "orw: arm SourceType::Mongo",
        "orw: wildcard SourceType",
        "grd: arm SourceType::Mysql",
        "grd: wildcard SourceType",
        "grd: compare SourceType::Mongo",
        "grd: wildcard SourceType",
        "le: compare SourceType::Postgres",
        "inner::deep: compare SourceType::Mysql",
        "mac: arg SourceType::Mysql",
        "K: arm SourceType::Mysql",
        "K: wildcard SourceType",
        "spl: arg SourceType::$",
        "whole: arg SourceType",
        "alias_self: compare SourceType::Mysql",
        "SourceType as Display::fmt: compare SourceType::Mysql",
        "Other as From<SourceType>::from: compare SourceType::Mysql",
    ]
    .map(|s| format!("x.rs::{s}"))
    .to_vec();
    assert_eq!(got, want);
}

#[test]
fn a_site_is_named_by_its_impl_type_and_its_variants_so_a_swap_or_a_move_changes_the_id() {
    let enums = vec![EngineEnum {
        name: "SourceType".to_string(),
        variants: ["Mysql", "Postgres"].map(String::from).to_vec(),
    }];
    let id = |code: &str| read_engine_sites("x.rs", &parse_product("x.rs", code), &enums);
    assert_ne!(
        id("fn f(t: SourceType) -> bool { t != SourceType::Mysql }"),
        id("fn f(t: SourceType) -> bool { t == SourceType::Postgres }")
    );
    assert_ne!(
        id("impl A { fn f(t: SourceType) -> bool { t == SourceType::Mysql } }"),
        id("impl B { fn f(t: SourceType) -> bool { t == SourceType::Mysql } }")
    );
}

#[test]
fn the_default_reader_sees_default_bodies_through_supertraits_dyn_blanket_impls_and_nested_modules()
{
    let sites = |code: &str| {
        Shapes::read(&[("x.rs".to_string(), parse_product("x.rs", code))]).default_sites()
    };
    let trait_source = |header: &str| {
        format!(
            "pub trait Source{header} {{ fn need(&self) -> u8; fn dflt(&self) -> u8 {{ 1 }} #[cfg(test)] fn t(&self) {{}} }}\n\
             pub trait BatchSink {{ fn d(&mut self) {{}} }}\n"
        )
    };
    let base = trait_source("");
    assert_eq!(
        sites(&base),
        Ok(vec![
            "x.rs::Source::dflt: default".to_string(),
            "x.rs::BatchSink::d: default".to_string()
        ])
    );
    let count = |code: &str| sites(code).map(|v| v.len());
    let with = |extra: &str| count(&format!("{base}{extra}"));
    assert_eq!(with("pub trait Sup { fn s(&self) {} }"), Ok(2));
    assert_eq!(
        count(&format!(
            "{}pub trait Sup {{ fn s(&self) {{}} }}",
            trait_source(": Sup")
        )),
        Ok(3),
        "a supertrait with a default"
    );
    assert_eq!(
        with("pub trait Ext: Source { fn e(&self) {} }"),
        Ok(3),
        "a subtrait with a default"
    );
    assert_eq!(with("impl dyn Source { pub fn z(&self) {} }"), Ok(3));
    assert_eq!(
        with(
            "pub trait Lent { fn l(&self) {} }\npub trait Holder: Source { fn h(&mut self) -> &mut dyn Lent; }"
        ),
        Ok(3),
        "a trait object a member hands out"
    );
    assert_eq!(
        with(
            "pub trait Lent { fn l(&self) {} }\npub trait Other { fn o(&mut self) -> &mut dyn Lent; }"
        ),
        Ok(2),
        "a trait object an unrelated trait hands out"
    );
    assert_eq!(
        with("pub trait E { fn z(&self); }\nimpl<T: Source + ?Sized> E for T { fn z(&self) {} }"),
        Ok(3)
    );
    assert_eq!(
        with("pub trait E { fn z(&self); }\nimpl<T> E for T where T: BatchSink { fn z(&self) {} }"),
        Ok(3)
    );
    assert_eq!(
        with("pub struct W<T>(T);\nimpl<T: Source> W<T> { fn z(&self) {} }"),
        Ok(2),
        "a wrapper type is no extension"
    );
    assert!(with("mod m { pub trait Source { fn z(&self) {} } }").is_err());
    assert_eq!(
        with("pub trait Zz { fn zn(&self) -> u8 { 0 } }\nimpl<T: Source + ?Sized> Zz for T {}"),
        Ok(3),
        "a blanket impl that takes a default"
    );
    assert_eq!(
        with(
            "pub trait Zz { fn zn(&self) -> u8 { 0 } }\nimpl<T: Source + ?Sized> Zz for T { fn zn(&self) -> u8 { 1 } }"
        ),
        Ok(3),
        "a blanket impl that overrides it is one extension method"
    );
    assert_eq!(
        with(
            "pub trait Y { fn y(&self) {} }\npub trait Zz: Y { fn zn(&self) {} }\nimpl<T: Source> Zz for T {}"
        ),
        Ok(4),
        "the defaults of the implemented trait and its supertrait"
    );
    assert_eq!(
        with("pub trait Zz where Self: Source { fn zn(&self) {} }"),
        Ok(3),
        "where Self: Source is a supertrait"
    );
    for dyn_self in [
        "Box<dyn Source>",
        "std::sync::Arc<dyn Source>",
        "&dyn Source",
        "Box<T>",
    ] {
        let generics = if dyn_self == "Box<T>" {
            "<T: Source>"
        } else {
            ""
        };
        assert_eq!(
            with(&format!("impl{generics} {dyn_self} {{ fn z(&self) {{}} }}")),
            Ok(3),
            "{dyn_self}"
        );
    }
    assert!(with("pub trait Zz: Source { m!(); }").is_err());
    assert!(with("pub trait Zz { fn z(&self); }\nimpl<T: Source> Zz for T { m!(); }").is_err());
}

#[test]
fn the_evasion_reader_refuses_each_shape_the_reader_cannot_resolve_and_passes_the_plain_ones() {
    let enums = vec![EngineEnum {
        name: "SourceType".to_string(),
        variants: ["Mysql", "Postgres"].map(String::from).to_vec(),
    }];
    let defined = parse_product(
        "t.rs",
        "pub trait Source {} pub trait BatchSink {} pub trait Helper {}",
    );
    let traits = Shapes::read(&[("t.rs".to_string(), defined)]).sets();
    let refused =
        |code: &str| read_evasions("x.rs", &parse_product("x.rs", code), &enums, &traits).len();
    for bad in [
        "type St = SourceType;",
        "type L = Vec<SourceType>;",
        "pub use crate::config::SourceType as Kind;",
        "pub(crate) use crate::config::SourceType::Mysql as My;",
        "pub use crate::config::SourceType::*;",
        "pub(crate) use crate::config::SourceType::Mysql;",
        "const MY: SourceType = SourceType::Mysql;",
        "static ST: [SourceType; 1] = [SourceType::Mysql];",
        "impl A { const E: SourceType = SourceType::Mysql; }",
        "impl SourceType { const E: SourceType = SourceType::Mysql; }",
        "impl SourceType { const ALL: Vec<SourceType> = Vec::new(); }",
        "impl SourceType { const ALL: [[SourceType; 1]; 1] = [[SourceType::Mysql]]; }",
        "impl Other { const ALL: [SourceType; 1] = [SourceType::Mysql]; }",
        "impl T for SourceType { const ALL: [SourceType; 1] = [SourceType::Mysql]; }",
        "impl SourceType { const OTHER: [SourceType; 1] = [SourceType::Mysql]; }",
        "trait T { const E: SourceType; }",
        "impl T for A { type Kind = SourceType; }",
        "fn f(t: SourceType) -> bool { t == <SourceType>::Mysql }",
        "use crate::config::SourceType as S;",
        "use crate::config::SourceType::Mysql as My;",
        "use crate::config::SourceType::{self as S};",
        "use crate::config::SourceType::*;",
        "use crate::config::SourceType::Mysql;",
        "use crate::source::Source as Src;",
        "use self::zzh::Helper as H;",
        "fn f() { use crate::source::BatchSink as B; }",
        "type D = Box<dyn Source>;",
        "type D = std::sync::Arc<dyn Source + Send>;",
        "type D = Box<dyn BatchSink>;",
        "impl T for A { type D = Box<dyn Source>; }",
        "#[path = \"other.rs\"] mod m;",
        "fn f() -> &'static str { include!(\"x.rs\") }",
    ] {
        assert_eq!(refused(bad), 1, "{bad}");
    }
    for ok in [
        "use crate::config::SourceType;",
        "fn f() { use crate::config::SourceType as S; }",
        "fn f() { use crate::config::SourceType::Mysql as My; }",
        "fn f() { use crate::config::SourceType::{self as S}; }",
        "fn f() { use crate::config::SourceType::*; }",
        "pub use base64::Engine as _;",
        "use crate::source::Source as _;",
        "use crate::other::Foreign as F;",
        "use mongodb::change_stream::Helper as H;",
        "use crate::source::Source;",
        "use crate::config::Other::Mysql;",
        "type D = Box<dyn Other>;",
        "mod m;",
        "const S: &str = include_str!(\"x.txt\");",
        "pub use crate::config::SourceType;",
        "use crate::config::Other as O;",
        "type Q = Other;",
        "const N: u8 = 1;",
        "impl SourceType { const ALL: [SourceType; 2] = [SourceType::Mysql, SourceType::Postgres]; }",
        "fn f(x: u8) -> u8 { <u8 as From<u8>>::from(x) }",
        "#[cfg(test)] type St = SourceType;",
    ] {
        assert_eq!(refused(ok), 0, "{ok}");
    }
}

#[test]
fn an_enum_is_engine_like_when_two_variants_name_or_start_with_an_engine() {
    let engines: Vec<String> = ["Postgres", "Mysql", "Mssql", "Oracle", "Mongo"]
        .map(String::from)
        .to_vec();
    let like = |vs: &[&str]| {
        names_engines(
            &vs.iter().map(|s| (*s).to_string()).collect::<Vec<_>>(),
            &engines,
        )
    };
    assert!(like(&["Oracle", "Mssql"]));
    assert!(like(&["Postgresql", "MariaDb", "Oracle", "Mssql"]));
    assert!(like(&["Mssql", "MssqlOffset", "Oracle"]));
    assert!(like(&["MySql", "Postgres"]));
    assert!(!like(&["Oracle", "Parquet", "Csv"]));
    assert!(!like(&["Full", "Incremental"]));
}

#[test]
fn a_rename_and_a_glob_through_it_are_read_within_the_file() {
    let enums = vec![EngineEnum {
        name: "SourceType".to_string(),
        variants: ["Mysql", "Postgres"].map(String::from).to_vec(),
    }];
    let code = "fn g(t: S) -> u8 { use S::*; match t { Mysql => 1, _ => 2 } }\n\
                use crate::config::SourceType as S;\n\
                fn c(t: S) -> bool { t == S::Mysql }";
    assert_eq!(
        read_engine_sites("x.rs", &parse_product("x.rs", code), &enums),
        [
            "x.rs::g: arm SourceType::Mysql",
            "x.rs::g: wildcard SourceType",
            "x.rs::c: compare SourceType::Mysql"
        ]
        .map(String::from)
        .to_vec()
    );
}
