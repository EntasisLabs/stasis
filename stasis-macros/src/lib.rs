use proc_macro::TokenStream;

use quote::{format_ident, quote};
use syn::parse::Parser;
use syn::{
    Expr, ExprLit, FnArg, ItemFn, Lit, LitStr, MetaNameValue, PathArguments, ReturnType, Type,
    punctuated::Punctuated,
};

#[proc_macro_attribute]
pub fn stasis_tool(attr: TokenStream, item: TokenStream) -> TokenStream {
    let parser = Punctuated::<MetaNameValue, syn::Token![,]>::parse_terminated;
    let args = match parser.parse(attr) {
        Ok(args) => args,
        Err(err) => return err.to_compile_error().into(),
    };

    let mut tool_name: Option<LitStr> = None;
    let mut description: Option<LitStr> = None;
    let mut crate_path_literal: Option<LitStr> = None;
    let mut output_schema_enabled = false;

    for arg in args {
        if arg.path.is_ident("name") {
            match arg.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(value),
                    ..
                }) => {
                    tool_name = Some(value);
                }
                _ => {
                    return syn::Error::new_spanned(arg.value, "name must be a string literal")
                        .to_compile_error()
                        .into();
                }
            }
            continue;
        }

        if arg.path.is_ident("description") {
            match arg.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(value),
                    ..
                }) => {
                    description = Some(value);
                }
                _ => {
                    return syn::Error::new_spanned(
                        arg.value,
                        "description must be a string literal",
                    )
                    .to_compile_error()
                    .into();
                }
            }
            continue;
        }

        if arg.path.is_ident("crate_path") {
            match arg.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(value),
                    ..
                }) => {
                    crate_path_literal = Some(value);
                }
                _ => {
                    return syn::Error::new_spanned(
                        arg.value,
                        "crate_path must be a string literal",
                    )
                    .to_compile_error()
                    .into();
                }
            }
            continue;
        }

        if arg.path.is_ident("output_schema") {
            match arg.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Bool(value),
                    ..
                }) => {
                    output_schema_enabled = value.value;
                }
                _ => {
                    return syn::Error::new_spanned(
                        arg.value,
                        "output_schema must be a bool literal",
                    )
                    .to_compile_error()
                    .into();
                }
            }
            continue;
        }

        return syn::Error::new_spanned(
            arg.path,
            "unsupported attribute key (expected: name, description, crate_path, output_schema)",
        )
        .to_compile_error()
        .into();
    }

    let item_fn = syn::parse_macro_input!(item as ItemFn);
    let fn_ident = item_fn.sig.ident.clone();

    let tool_name = match tool_name {
        Some(name) => name,
        None => {
            return syn::Error::new_spanned(
                item_fn.sig.ident,
                "missing required attribute argument: name = \"...\"",
            )
            .to_compile_error()
            .into();
        }
    };

    if item_fn.sig.asyncness.is_none() {
        return syn::Error::new_spanned(item_fn.sig.fn_token, "stasis_tool function must be async")
            .to_compile_error()
            .into();
    }

    if !item_fn.sig.generics.params.is_empty() || item_fn.sig.generics.where_clause.is_some() {
        return syn::Error::new_spanned(
            item_fn.sig.generics,
            "stasis_tool functions must not use generics",
        )
        .to_compile_error()
        .into();
    }

    if item_fn.sig.inputs.len() != 1 {
        return syn::Error::new_spanned(
            item_fn.sig.inputs,
            "stasis_tool function must accept exactly one typed argument",
        )
        .to_compile_error()
        .into();
    }

    let input_ty = match item_fn.sig.inputs.first() {
        Some(FnArg::Typed(pat_ty)) => pat_ty.ty.clone(),
        Some(FnArg::Receiver(receiver)) => {
            return syn::Error::new_spanned(
                receiver,
                "stasis_tool function must not use a self receiver",
            )
            .to_compile_error()
            .into();
        }
        None => unreachable!(),
    };

    let output_ty = match extract_result_output_type(&item_fn.sig.output) {
        Ok(output) => output,
        Err(err) => return err.to_compile_error().into(),
    };

    let struct_name = format_ident!("{}Tool", to_pascal_case(&fn_ident.to_string()));
    let ctor_name = format_ident!("{}_tool", fn_ident);

    let crate_path_lit =
        crate_path_literal.unwrap_or_else(|| LitStr::new("stasis", fn_ident.span()));
    let crate_path = match syn::parse_str::<syn::Path>(&crate_path_lit.value()) {
        Ok(path) => path,
        Err(err) => return err.to_compile_error().into(),
    };

    let description_expr = match description {
        Some(value) => quote! { ::core::option::Option::Some(#value) },
        None => quote! { ::core::option::Option::None },
    };

    let output_schema_impl = if output_schema_enabled {
        quote! {
            fn output_schema(&self) -> ::core::option::Option<#crate_path::macro_support::serde_json::Value> {
                fn __assert_output_schema_traits<T: #crate_path::macro_support::schemars::JsonSchema>() {}
                __assert_output_schema_traits::<#output_ty>();

                let schema = #crate_path::macro_support::schemars::schema_for!(#output_ty);
                #crate_path::macro_support::serde_json::to_value(schema.schema).ok()
            }
        }
    } else {
        quote! {}
    };

    let expanded = quote! {
        #item_fn

        #[derive(Clone, Copy, Debug, Default)]
        pub struct #struct_name;

        #[cfg_attr(not(target_arch = "wasm32"), #crate_path::macro_support::async_trait::async_trait)]
        #[cfg_attr(target_arch = "wasm32", #crate_path::macro_support::async_trait::async_trait(?Send))]
        impl #crate_path::application::orchestration::tool_registry::StasisTool for #struct_name {
            fn name(&self) -> &str {
                #tool_name
            }

            fn description(&self) -> ::core::option::Option<&str> {
                #description_expr
            }

            fn input_schema(&self) -> ::core::option::Option<#crate_path::macro_support::serde_json::Value> {
                fn __assert_input_traits<T: #crate_path::macro_support::schemars::JsonSchema + #crate_path::macro_support::serde::de::DeserializeOwned>() {}
                __assert_input_traits::<#input_ty>();

                let schema = #crate_path::macro_support::schemars::schema_for!(#input_ty);
                #crate_path::macro_support::serde_json::to_value(schema.schema).ok()
            }

            #output_schema_impl

            async fn invoke(
                &self,
                input: #crate_path::macro_support::serde_json::Value,
            ) -> #crate_path::domain::errors::Result<#crate_path::macro_support::serde_json::Value> {
                fn __assert_output_traits<T: #crate_path::macro_support::serde::Serialize>() {}
                __assert_output_traits::<#output_ty>();

                let parsed_input: #input_ty = #crate_path::macro_support::serde_json::from_value(input).map_err(|err| {
                    #crate_path::domain::errors::StasisError::PortFailure(
                        format!("invalid input for tool '{}': {}", #tool_name, err)
                    )
                })?;

                let output: #output_ty = #fn_ident(parsed_input).await?;

                #crate_path::macro_support::serde_json::to_value(output).map_err(|err| {
                    #crate_path::domain::errors::StasisError::PortFailure(
                        format!("failed to serialize output for tool '{}': {}", #tool_name, err)
                    )
                })
            }
        }

        pub fn #ctor_name() -> #struct_name {
            #struct_name
        }
    };

    expanded.into()
}

fn extract_result_output_type(output: &ReturnType) -> syn::Result<Type> {
    let ReturnType::Type(_, ty) = output else {
        return Err(syn::Error::new_spanned(
            output,
            "stasis_tool function must return Result<OutputType>",
        ));
    };

    let Type::Path(type_path) = ty.as_ref() else {
        return Err(syn::Error::new_spanned(
            ty,
            "stasis_tool function must return Result<OutputType>",
        ));
    };

    let Some(segment) = type_path.path.segments.last() else {
        return Err(syn::Error::new_spanned(
            type_path,
            "unable to parse function return type",
        ));
    };

    if segment.ident != "Result" {
        return Err(syn::Error::new_spanned(
            segment,
            "stasis_tool function must return Result<OutputType>",
        ));
    }

    let PathArguments::AngleBracketed(args) = &segment.arguments else {
        return Err(syn::Error::new_spanned(
            segment,
            "stasis_tool function must return Result<OutputType>",
        ));
    };

    let Some(first_arg) = args.args.first() else {
        return Err(syn::Error::new_spanned(
            args,
            "stasis_tool function must return Result<OutputType>",
        ));
    };

    let syn::GenericArgument::Type(output_ty) = first_arg else {
        return Err(syn::Error::new_spanned(
            first_arg,
            "stasis_tool function must return Result<OutputType>",
        ));
    };

    Ok(output_ty.clone())
}

fn to_pascal_case(value: &str) -> String {
    let mut output = String::new();

    for part in value
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|part| !part.is_empty())
    {
        let mut chars = part.chars();
        if let Some(first) = chars.next() {
            output.push(first.to_ascii_uppercase());
            output.push_str(chars.as_str());
        }
    }

    if output.is_empty() {
        "StasisToolGenerated".to_string()
    } else {
        output
    }
}

/// Derives [`StasisJob`](stasis::domain::runtime::typed_contract::StasisJob) for a
/// serializable struct using `#[stasis_job(...)]` attributes.
///
/// Supported attributes:
/// - `name = "example.generate_report"` (required)
/// - `version = 1` (optional, defaults to `1`)
/// - `output = ReportResult` (optional, defaults to `()`)
/// - `description = "..."` (optional)
/// - `queue = "..."` (optional)
/// - `priority = 100` (optional)
/// - `max_attempts = 3` (optional)
/// - `timeout_secs = 60` (optional)
/// - `input_schema = true` (optional; requires `schemars::JsonSchema` on `Self`)
/// - `output_schema = true` (optional; requires `schemars::JsonSchema` on `Output`)
/// - `schema = true` (optional shorthand enabling both `input_schema` and `output_schema`)
/// - `crate_path = "stasis"` (optional, defaults to `"stasis"`)
#[proc_macro_derive(StasisJob, attributes(stasis_job))]
pub fn derive_stasis_job(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    let ident = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let mut name: Option<LitStr> = None;
    let mut version: Option<u32> = None;
    let mut output_ty: Option<Type> = None;
    let mut description: Option<LitStr> = None;
    let mut queue: Option<LitStr> = None;
    let mut priority: Option<i32> = None;
    let mut max_attempts: Option<u32> = None;
    let mut timeout_secs: Option<u64> = None;
    let mut input_schema_enabled = false;
    let mut output_schema_enabled = false;
    let mut crate_path_literal: Option<LitStr> = None;

    for attr in &input.attrs {
        if !attr.path().is_ident("stasis_job") {
            continue;
        }
        let parsed = attr.parse_args_with(
            Punctuated::<MetaNameValue, syn::Token![,]>::parse_terminated,
        );
        let args = match parsed {
            Ok(args) => args,
            Err(err) => return err.to_compile_error().into(),
        };

        for arg in args {
            if arg.path.is_ident("name") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Str(value),
                        ..
                    }) => name = Some(value),
                    _ => {
                        return syn::Error::new_spanned(arg.value, "name must be a string literal")
                            .to_compile_error()
                            .into();
                    }
                }
            } else if arg.path.is_ident("version") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Int(value),
                        ..
                    }) => match value.base10_parse::<u32>() {
                        Ok(v) => version = Some(v),
                        Err(err) => return err.to_compile_error().into(),
                    },
                    _ => {
                        return syn::Error::new_spanned(
                            arg.value,
                            "version must be a u32 integer literal",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else if arg.path.is_ident("output") {
                let ty_tokens = quote! { #arg.value };
                let _ = ty_tokens;
                let expr = arg.value;
                match syn::parse2::<Type>(quote! { #expr }) {
                    Ok(ty) => output_ty = Some(ty),
                    Err(err) => {
                        return syn::Error::new_spanned(
                            expr,
                            format!("output must be a valid Rust type: {err}"),
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else if arg.path.is_ident("description") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Str(value),
                        ..
                    }) => description = Some(value),
                    _ => {
                        return syn::Error::new_spanned(
                            arg.value,
                            "description must be a string literal",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else if arg.path.is_ident("queue") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Str(value),
                        ..
                    }) => queue = Some(value),
                    _ => {
                        return syn::Error::new_spanned(arg.value, "queue must be a string literal")
                            .to_compile_error()
                            .into();
                    }
                }
            } else if arg.path.is_ident("priority") {
                match &arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Int(value),
                        ..
                    }) => match value.base10_parse::<i32>() {
                        Ok(v) => priority = Some(v),
                        Err(err) => return err.to_compile_error().into(),
                    },
                    Expr::Unary(syn::ExprUnary {
                        op: syn::UnOp::Neg(_),
                        expr,
                        ..
                    }) => match expr.as_ref() {
                        Expr::Lit(ExprLit {
                            lit: Lit::Int(value),
                            ..
                        }) => match value.base10_parse::<i32>() {
                            Ok(v) => priority = Some(-v),
                            Err(err) => return err.to_compile_error().into(),
                        },
                        _ => {
                            return syn::Error::new_spanned(
                                &arg.value,
                                "priority must be an i32 integer literal",
                            )
                            .to_compile_error()
                            .into();
                        }
                    },
                    _ => {
                        return syn::Error::new_spanned(
                            arg.value,
                            "priority must be an i32 integer literal",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else if arg.path.is_ident("max_attempts") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Int(value),
                        ..
                    }) => match value.base10_parse::<u32>() {
                        Ok(v) => max_attempts = Some(v),
                        Err(err) => return err.to_compile_error().into(),
                    },
                    _ => {
                        return syn::Error::new_spanned(
                            arg.value,
                            "max_attempts must be a u32 integer literal",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else if arg.path.is_ident("timeout_secs") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Int(value),
                        ..
                    }) => match value.base10_parse::<u64>() {
                        Ok(v) => timeout_secs = Some(v),
                        Err(err) => return err.to_compile_error().into(),
                    },
                    _ => {
                        return syn::Error::new_spanned(
                            arg.value,
                            "timeout_secs must be a u64 integer literal",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else if arg.path.is_ident("input_schema") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Bool(value),
                        ..
                    }) => input_schema_enabled = value.value,
                    _ => {
                        return syn::Error::new_spanned(
                            arg.value,
                            "input_schema must be a bool literal",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else if arg.path.is_ident("output_schema") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Bool(value),
                        ..
                    }) => output_schema_enabled = value.value,
                    _ => {
                        return syn::Error::new_spanned(
                            arg.value,
                            "output_schema must be a bool literal",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else if arg.path.is_ident("schema") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Bool(value),
                        ..
                    }) => {
                        input_schema_enabled = value.value;
                        output_schema_enabled = value.value;
                    }
                    _ => {
                        return syn::Error::new_spanned(
                            arg.value,
                            "schema must be a bool literal",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else if arg.path.is_ident("crate_path") {
                match arg.value {
                    Expr::Lit(ExprLit {
                        lit: Lit::Str(value),
                        ..
                    }) => crate_path_literal = Some(value),
                    _ => {
                        return syn::Error::new_spanned(
                            arg.value,
                            "crate_path must be a string literal",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            } else {
                return syn::Error::new_spanned(
                    arg.path,
                    "unsupported stasis_job attribute key (expected: name, version, output, description, queue, priority, max_attempts, timeout_secs, input_schema, output_schema, schema, crate_path)",
                )
                .to_compile_error()
                .into();
            }
        }
    }

    let Some(name) = name else {
        return syn::Error::new_spanned(
            ident,
            "missing required #[stasis_job(name = \"...\")] attribute",
        )
        .to_compile_error()
        .into();
    };
    let version = version.unwrap_or(1);
    let output_ty = output_ty.unwrap_or_else(|| syn::parse_quote! { () });
    let crate_path_lit =
        crate_path_literal.unwrap_or_else(|| LitStr::new("stasis", ident.span()));
    let crate_path = match syn::parse_str::<syn::Path>(&crate_path_lit.value()) {
        Ok(path) => path,
        Err(err) => return err.to_compile_error().into(),
    };

    let mut decl_chain = quote! {
        #crate_path::domain::runtime::typed_contract::JobDeclaration::default()
    };
    if let Some(q) = queue {
        decl_chain = quote! { #decl_chain.queue(#q) };
    }
    if let Some(p) = priority {
        decl_chain = quote! { #decl_chain.priority(#p) };
    }
    if let Some(attempts) = max_attempts {
        decl_chain = quote! {
            #decl_chain.retry(#crate_path::domain::runtime::typed_contract::RetryPolicy::exponential(#attempts))
        };
    }
    if let Some(secs) = timeout_secs {
        decl_chain = quote! { #decl_chain.timeout(::core::time::Duration::from_secs(#secs)) };
    }
    if let Some(ref desc) = description {
        decl_chain = quote! { #decl_chain.description(#desc) };
    }

    let description_fn = match description {
        Some(desc) => quote! {
            fn description() -> ::core::option::Option<&'static str> {
                ::core::option::Option::Some(#desc)
            }
        },
        None => quote! {},
    };

    let input_schema_fn = if input_schema_enabled {
        quote! {
            fn input_schema() -> ::core::option::Option<#crate_path::macro_support::serde_json::Value> {
                let schema = #crate_path::macro_support::schemars::schema_for!(Self);
                #crate_path::macro_support::serde_json::to_value(schema.schema).ok()
            }
        }
    } else {
        quote! {}
    };

    let output_schema_fn = if output_schema_enabled {
        quote! {
            fn output_schema() -> ::core::option::Option<#crate_path::macro_support::serde_json::Value> {
                let schema = #crate_path::macro_support::schemars::schema_for!(#output_ty);
                #crate_path::macro_support::serde_json::to_value(schema.schema).ok()
            }
        }
    } else {
        quote! {}
    };

    let expanded = quote! {
        impl #impl_generics #crate_path::domain::runtime::typed_contract::StasisJob for #ident #ty_generics #where_clause {
            const NAME: &'static str = #name;
            const VERSION: u32 = #version;
            type Output = #output_ty;

            fn declaration() -> #crate_path::domain::runtime::typed_contract::JobDeclaration {
                #decl_chain
            }

            #description_fn
            #input_schema_fn
            #output_schema_fn
        }
    };

    expanded.into()
}
