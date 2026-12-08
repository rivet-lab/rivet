//! Engine-interface debt: each engine branch in shared code and each default-bodied method of `Source` and `BatchSink` is a ledger line that only shrinks.

use std::collections::HashMap;

use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::visit_mut::{self, VisitMut};
use syn::{
    Attribute, BinOp, Block, Expr, ExprBinary, ExprLet, ExprMatch, ExprPath, ExprStruct, ImplItem,
    Item, ItemEnum, ItemImpl, ItemTrait, Macro, Meta, Pat, PatIdent, PatStruct, PatTupleStruct,
    Stmt, Token, TraitItem, Type, UnOp, UseTree,
};

use crate::error_code_ratchet::product_sources;
use crate::invariant_ratchets::rel;
use crate::site_ledger::{hold, number};

/// Name and defining file of every enum whose variants name an engine.
const ENGINE_ENUMS: &[(&str, &str)] = &[
    ("SourceType", "src/config/source.rs"),
    ("CdcEngine", "src/source/cdc/mod.rs"),
    ("CdcEngineOpts", "src/source/cdc/mod.rs"),
    ("Engine", "src/types/override_table.rs"),
    ("SourceEngine", "src/load/cdc.rs"),
];

/// The dispatch enum whose variants name the per-engine source directories.
const ENGINE_ENUM_OF_DIRS: &str = "SourceType";

/// The traits whose default-bodied methods are ledgered.
const LEDGERED_TRAITS: &[&str] = &["Source", "BatchSink"];

const REMEDY_ENGINE: &str = "a decision on the engine belongs behind the engine interface (a trait step, the dialect module or a capability answer), not in shared code";

const REMEDY_DEFAULTS: &str = "a default body lets an engine skip a decision; make the method required or answer it as a capability";

/// An engine enum with its variants read from its definition.
struct EngineEnum {
    name: String,
    variants: Vec<String>,
}

/// The attributes of an item, for the item kinds that can hold code.
fn item_attrs(i: &Item) -> &[Attribute] {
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
        Meta::NameValue(_) => false,
    }
}

/// Whether the attributes make the item test-only.
fn test_only(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|a| {
        a.path().is_ident("test")
            || (a.path().is_ident("cfg") && a.parse_args::<Meta>().is_ok_and(|m| cfg_is_test(&m)))
    })
}

/// Removes every `cfg(test)` item from a parsed file.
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
}

/// `text` parsed as a file with its test-only items removed.
fn parse_product(file: &str, text: &str) -> syn::File {
    let mut ast =
        syn::parse_file(text).unwrap_or_else(|e| panic!("{file}: syn cannot parse it: {e}"));
    StripTests.visit_file_mut(&mut ast);
    ast
}

/// Every product file of `src/` parsed, test-only code removed, with its crate-relative path.
fn product_asts() -> Vec<(String, syn::File)> {
    product_sources("src")
        .into_iter()
        .map(|(path, _)| {
            let r = rel(&path);
            let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{r}: {e}"));
            let ast = parse_product(&r, &text);
            (r, ast)
        })
        .collect()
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
                .find_map(|i| match i {
                    Item::Enum(e) if e.ident == name => Some(e),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("{home} no longer defines `enum {name}`"));
            EngineEnum {
                name: (*name).to_string(),
                variants: def.variants.iter().map(|v| v.ident.to_string()).collect(),
            }
        })
        .collect()
}

/// The enums, imports and renames a file brings in scope, for resolving a path to an engine variant.
struct Scope<'a> {
    enums: &'a [EngineEnum],
    aliases: HashMap<String, usize>,
    bare: HashMap<String, (usize, String)>,
}

impl<'a> Scope<'a> {
    /// The scope of `ast`: every `use` in it, at any depth, that names an engine enum or one of its variants.
    fn of(enums: &'a [EngineEnum], ast: &syn::File) -> Self {
        let mut s = Scope {
            enums,
            aliases: HashMap::new(),
            bare: HashMap::new(),
        };
        let mut uses = Uses(&mut s);
        uses.visit_file(ast);
        s
    }

    /// The engine enum named `name`.
    fn enum_named(&self, name: &str) -> Option<usize> {
        self.enums.iter().position(|e| e.name == name)
    }

    /// Records one `use` leaf: `prefix` is the path before it, `name` the imported item, `alias` the name it is bound to.
    fn leaf(&mut self, prefix: &[String], name: &str, alias: &str) {
        if let Some(i) = self.enum_named(name) {
            self.aliases.insert(alias.to_string(), i);
        } else if let Some(i) = prefix.last().and_then(|p| self.enum_named(p))
            && self.enums[i].variants.iter().any(|v| v == name)
        {
            self.bare.insert(alias.to_string(), (i, name.to_string()));
        }
    }

    /// Walks one `use` tree.
    fn tree(&mut self, t: &UseTree, prefix: &mut Vec<String>) {
        match t {
            UseTree::Path(p) => {
                prefix.push(p.ident.to_string());
                self.tree(&p.tree, prefix);
                prefix.pop();
            }
            UseTree::Name(n) => {
                let name = n.ident.to_string();
                self.leaf(prefix, &name, &name);
            }
            UseTree::Rename(r) => self.leaf(prefix, &r.ident.to_string(), &r.rename.to_string()),
            UseTree::Glob(_) => {
                if let Some(i) = prefix.last().and_then(|p| self.enum_named(p)) {
                    for v in &self.enums[i].variants {
                        self.bare.insert(v.clone(), (i, v.clone()));
                    }
                }
            }
            UseTree::Group(g) => g.items.iter().for_each(|t| self.tree(t, prefix)),
        }
    }

    /// Whether the path `segs` names a variant of an engine enum; `self_enum` is what `Self` stands for.
    fn names_variant(&self, segs: &[String], self_enum: Option<usize>) -> bool {
        match segs {
            [one] => self.bare.contains_key(one),
            [.., owner, variant] => {
                let idx = if owner == "Self" {
                    self_enum
                } else {
                    self.aliases
                        .get(owner)
                        .copied()
                        .or_else(|| self.enum_named(owner))
                };
                idx.is_some_and(|i| self.enums[i].variants.iter().any(|v| v == variant))
            }
            [] => false,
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

/// Counts the engine variants a pattern names.
struct PatHits<'s, 'a> {
    scope: &'s Scope<'a>,
    self_enum: Option<usize>,
    hits: usize,
}

impl<'ast> Visit<'ast> for PatHits<'_, '_> {
    fn visit_expr_path(&mut self, i: &'ast ExprPath) {
        if self.scope.names_variant(&segments(&i.path), self.self_enum) {
            self.hits += 1;
        }
    }

    fn visit_pat_tuple_struct(&mut self, i: &'ast PatTupleStruct) {
        if self.scope.names_variant(&segments(&i.path), self.self_enum) {
            self.hits += 1;
        }
        visit::visit_pat_tuple_struct(self, i);
    }

    fn visit_pat_struct(&mut self, i: &'ast PatStruct) {
        if self.scope.names_variant(&segments(&i.path), self.self_enum) {
            self.hits += 1;
        }
        visit::visit_pat_struct(self, i);
    }

    fn visit_pat_ident(&mut self, i: &'ast PatIdent) {
        if i.subpat.is_none() && self.scope.bare.contains_key(&i.ident.to_string()) {
            self.hits += 1;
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

/// Reads the engine branches of one file as `file::fn: kind` ids.
struct Reader<'s, 'a> {
    file: &'s str,
    scope: &'s Scope<'a>,
    self_enums: Vec<Option<usize>>,
    fns: Vec<String>,
    sites: Vec<String>,
}

impl<'s, 'a> Reader<'s, 'a> {
    /// A reader of `file` over `scope`.
    fn new(file: &'s str, scope: &'s Scope<'a>) -> Self {
        Reader {
            file,
            scope,
            self_enums: Vec::new(),
            fns: Vec::new(),
            sites: Vec::new(),
        }
    }

    /// What `Self` stands for here.
    fn self_enum(&self) -> Option<usize> {
        self.self_enums.last().copied().flatten()
    }

    /// Records one site of `kind` in the current function.
    fn push(&mut self, kind: &str) {
        let f = self.fns.last().map_or("-", String::as_str);
        self.sites.push(format!("{}::{f}: {kind}", self.file));
    }

    /// Whether the path names an engine variant here.
    fn engine_path(&self, p: &syn::Path) -> bool {
        self.scope.names_variant(&segments(p), self.self_enum())
    }

    /// How many engine variants the pattern names.
    fn pat_hits(&self, p: &Pat) -> usize {
        let mut h = PatHits {
            scope: self.scope,
            self_enum: self.self_enum(),
            hits: 0,
        };
        h.visit_pat(p);
        h.hits
    }

    /// Whether the operand is an engine variant, through references, parentheses and derefs.
    fn engine_operand(&self, e: &Expr) -> bool {
        match e {
            Expr::Path(p) => p.qself.is_none() && self.engine_path(&p.path),
            Expr::Reference(r) => self.engine_operand(&r.expr),
            Expr::Paren(p) => self.engine_operand(&p.expr),
            Expr::Group(g) => self.engine_operand(&g.expr),
            Expr::Unary(u) if matches!(u.op, UnOp::Deref(_)) => self.engine_operand(&u.expr),
            _ => false,
        }
    }

    /// The engine variants a macro's raw tokens name.
    fn token_hits(&self, ts: proc_macro2::TokenStream) -> usize {
        let mut flat = Vec::new();
        flatten(ts, &mut flat);
        flat.windows(4)
            .filter(|w| w[1] == ":" && w[2] == ":")
            .filter(|w| {
                self.scope
                    .names_variant(&[w[0].clone(), w[3].clone()], self.self_enum())
            })
            .count()
    }
}

/// Whether the arm pattern takes every value left.
fn catch_all(p: &Pat) -> bool {
    match p {
        Pat::Wild(_) => true,
        Pat::Ident(i) => i.subpat.is_none() && i.by_ref.is_none(),
        _ => false,
    }
}

impl<'ast> Visit<'ast> for Reader<'_, '_> {
    fn visit_item_fn(&mut self, i: &'ast syn::ItemFn) {
        self.fns.push(i.sig.ident.to_string());
        visit::visit_item_fn(self, i);
        self.fns.pop();
    }

    fn visit_impl_item_fn(&mut self, i: &'ast syn::ImplItemFn) {
        self.fns.push(i.sig.ident.to_string());
        visit::visit_impl_item_fn(self, i);
        self.fns.pop();
    }

    fn visit_trait_item_fn(&mut self, i: &'ast syn::TraitItemFn) {
        self.fns.push(i.sig.ident.to_string());
        visit::visit_trait_item_fn(self, i);
        self.fns.pop();
    }

    fn visit_item_impl(&mut self, i: &'ast ItemImpl) {
        let owner = match &*i.self_ty {
            Type::Path(p) => p
                .path
                .segments
                .last()
                .map(|s| s.ident.to_string())
                .and_then(|n| {
                    self.scope
                        .aliases
                        .get(&n)
                        .copied()
                        .or_else(|| self.scope.enum_named(&n))
                }),
            _ => None,
        };
        self.self_enums.push(owner);
        visit::visit_item_impl(self, i);
        self.self_enums.pop();
    }

    fn visit_expr_match(&mut self, i: &'ast ExprMatch) {
        self.visit_expr(&i.expr);
        let over_engine = i.arms.iter().any(|a| self.pat_hits(&a.pat) > 0);
        for arm in &i.arms {
            if self.pat_hits(&arm.pat) > 0 {
                self.push("arm");
            } else if over_engine && catch_all(&arm.pat) {
                self.push("wildcard");
            }
            if let Some((_, g)) = &arm.guard {
                self.visit_expr(g);
            }
            self.visit_expr(&arm.body);
        }
    }

    fn visit_expr_binary(&mut self, i: &'ast ExprBinary) {
        if matches!(i.op, BinOp::Eq(_) | BinOp::Ne(_)) {
            let (l, r) = (self.engine_operand(&i.left), self.engine_operand(&i.right));
            if l || r {
                self.push("compare");
            }
            if !l {
                self.visit_expr(&i.left);
            }
            if !r {
                self.visit_expr(&i.right);
            }
            return;
        }
        visit::visit_expr_binary(self, i);
    }

    fn visit_expr_let(&mut self, i: &'ast ExprLet) {
        if self.pat_hits(&i.pat) > 0 {
            self.push("compare");
        }
        self.visit_expr(&i.expr);
    }

    fn visit_expr_path(&mut self, i: &'ast ExprPath) {
        if i.qself.is_none() && self.engine_path(&i.path) {
            self.push("arg");
        }
        visit::visit_expr_path(self, i);
    }

    fn visit_expr_struct(&mut self, i: &'ast ExprStruct) {
        if self.engine_path(&i.path) {
            self.push("arg");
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
                if self.pat_hits(&p) > 0 {
                    self.push("compare");
                }
                self.visit_expr(&e);
                if let Some(g) = &guard {
                    self.visit_expr(g);
                }
            } else if self.token_hits(m.tokens.clone()) > 0 {
                self.push("compare");
            }
        } else if let Ok(args) = m.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated)
        {
            args.iter().for_each(|a| self.visit_expr(a));
        } else {
            for _ in 0..self.token_hits(m.tokens.clone()) {
                self.push("arg");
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

/// The directories of the per-engine source modules, read from the variants of the dispatch enum.
fn engine_dirs(enums: &[EngineEnum]) -> Vec<String> {
    enums
        .iter()
        .filter(|e| e.name == ENGINE_ENUM_OF_DIRS)
        .flat_map(|e| e.variants.iter())
        .map(|v| format!("src/source/{}/", v.to_lowercase()))
        .collect()
}

/// Every engine branch of shared product code, numbered.
fn engine_branch_sites(files: &[(String, syn::File)], enums: &[EngineEnum]) -> Vec<String> {
    let dirs = engine_dirs(enums);
    number(
        files
            .iter()
            .filter(|(f, _)| !dirs.iter().any(|d| f.starts_with(d)))
            .flat_map(|(f, ast)| read_engine_sites(f, ast, enums))
            .collect(),
    )
}

/// The default-bodied methods of the trait `name` in `ast`, as `file::Trait::method: default` ids.
fn trait_defaults(file: &str, ast: &syn::File, name: &str) -> Option<Vec<String>> {
    ast.items.iter().find_map(|i| match i {
        Item::Trait(t) if t.ident == name => Some(
            t.items
                .iter()
                .filter_map(|it| match it {
                    TraitItem::Fn(f) if f.default.is_some() => {
                        Some(format!("{file}::{name}::{}: default", f.sig.ident))
                    }
                    _ => None,
                })
                .collect(),
        ),
        _ => None,
    })
}

/// The default-bodied methods of every ledgered trait; a trait found in no file or two is a panic.
fn default_method_sites(files: &[(String, syn::File)]) -> Vec<String> {
    LEDGERED_TRAITS
        .iter()
        .flat_map(|name| {
            let mut found: Vec<Vec<String>> = files
                .iter()
                .filter_map(|(f, ast)| trait_defaults(f, ast, name))
                .collect();
            assert!(
                found.len() == 1,
                "trait {name} is defined in {} product files: the ledger reads one",
                found.len()
            );
            found.remove(0)
        })
        .collect()
}

/// Counts the definitions of each name and the enums that look like engine enums.
struct Definitions {
    names: HashMap<String, usize>,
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
        let vs: Vec<String> = i
            .variants
            .iter()
            .map(|v| v.ident.to_string().to_lowercase())
            .collect();
        if vs.iter().any(|v| v == "postgres") && vs.iter().any(|v| v == "mysql") {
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

#[test]
fn engine_branches_are_each_listed() {
    let files = product_asts();
    let enums = engine_enums(&files);
    hold(
        "engine-branches",
        &engine_branch_sites(&files, &enums),
        REMEDY_ENGINE,
    );
}

#[test]
fn source_trait_defaults_are_each_listed() {
    hold(
        "source-trait-defaults",
        &default_method_sites(&product_asts()),
        REMEDY_DEFAULTS,
    );
}

#[test]
fn the_engine_enums_are_the_listed_ones_and_their_names_are_unique() {
    let files = product_asts();
    let mut d = Definitions {
        names: HashMap::new(),
        engine_like: Vec::new(),
    };
    files.iter().for_each(|(_, ast)| d.visit_file(ast));
    for (name, _) in ENGINE_ENUMS {
        assert_eq!(
            d.names.get(*name),
            Some(&1),
            "`{name}` must be defined once in src/: the reader resolves paths by this name"
        );
    }
    let unlisted: Vec<&String> = d
        .engine_like
        .iter()
        .filter(|n| !ENGINE_ENUMS.iter().any(|(l, _)| l == n))
        .collect();
    assert!(
        unlisted.is_empty(),
        "enum(s) {unlisted:?} name Postgres and MySQL variants: add them to ENGINE_ENUMS"
    );
}

#[test]
fn every_per_engine_directory_exists_and_holds_product_files() {
    let files = product_asts();
    let enums = engine_enums(&files);
    for dir in engine_dirs(&enums) {
        assert!(
            files.iter().any(|(f, _)| f.starts_with(&dir)),
            "{dir} holds no product file: the shared-code filter reads the wrong path"
        );
    }
}

/// A source with every shape the reader must count and every near miss it must not.
const READER_CODE: &str = r##"
use crate::config::SourceType as S;
use crate::config::SourceType::*;
fn cmp(t: SourceType) -> bool { t == SourceType::Mysql }
fn ne(t: SourceType) -> bool { SourceType::Mysql != t }
fn arms(t: SourceType) -> u8 { match t { SourceType::Mysql => 1, S::Postgres | S::Mssql => 2, _ => 3 } }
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
"##;

#[test]
fn the_reader_counts_engine_branches_and_not_comments_strings_or_test_code() {
    let enums = vec![EngineEnum {
        name: "SourceType".to_string(),
        variants: ["Mysql", "Postgres", "Mssql"].map(String::from).to_vec(),
    }];
    let ast = parse_product("x.rs", READER_CODE);
    let got = read_engine_sites("x.rs", &ast, &enums);
    let want: Vec<String> = [
        "cmp: compare",
        "ne: compare",
        "arms: arm",
        "arms: arm",
        "arms: wildcard",
        "mat: compare",
        "arg: arg",
        "conv: compare",
        "is: compare",
        "m: arm",
        "m: wildcard",
        "bare: arm",
        "bare: wildcard",
    ]
    .map(|s| format!("x.rs::{s}"))
    .to_vec();
    assert_eq!(got, want);
}

#[test]
fn the_default_reader_sees_a_default_body_and_not_a_required_method() {
    let ast = parse_product(
        "x.rs",
        "pub trait Source { fn need(&self) -> u8; fn dflt(&self) -> u8 { 1 } #[cfg(test)] fn t(&self) {} }\n\
         pub trait Other { fn d(&self) {} }",
    );
    assert_eq!(
        trait_defaults("x.rs", &ast, "Source"),
        Some(vec!["x.rs::Source::dflt: default".to_string()])
    );
    assert_eq!(trait_defaults("x.rs", &ast, "Missing"), None);
}
