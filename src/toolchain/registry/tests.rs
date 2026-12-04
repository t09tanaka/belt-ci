use super::*;
use crate::toolchain::versions::{Declaration, Location, MatchPolicy, Scope};
use std::os::unix::fs::PermissionsExt;
struct Fixture {
    _temp: tempfile::TempDir,
    state: PathBuf,
    profile: Profile,
    config: Configuration,
}
impl Fixture {
    fn new(kind: AdapterKind, tool: &str) -> Self {
        let temp = crate::test_tmp::tempdir().unwrap();
        let state = std::fs::canonicalize(temp.path()).unwrap();
        std::fs::create_dir(state.join("toolchains")).unwrap();
        std::fs::set_permissions(
            state.join("toolchains"),
            std::fs::Permissions::from_mode(0o700),
        )
        .unwrap();
        let manager = state.join("manager");
        // Never run. A visible marker would detect accidental manager discovery.
        std::fs::write(
            &manager,
            format!(
                "#!/bin/sh\necho ran > '{}/manager-ran'\nexit 91\n",
                state.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&manager, std::fs::Permissions::from_mode(0o700)).unwrap();
        let node = state.join("node");
        std::fs::copy(&manager, &node).unwrap();
        let node_build = state.join("node-build");
        std::fs::copy(&manager, &node_build).unwrap();
        let profiles = format!("schema_version=1\nactive='test'\n[profiles.test]\npath=[{:?}]\nshell='/bin/sh'\ncache_namespace='test'\n",state.to_str().unwrap());
        std::fs::write(state.join("profiles.toml"), profiles).unwrap();
        std::fs::set_permissions(
            state.join("profiles.toml"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        let profile = Profile::load(&state, &BTreeMap::new()).unwrap();
        let config = Configuration {
            schema_version: 1,
            active_profile: profile.name().into(),
            profile_definition: profile.definition_digest().clone(),
            recipes: vec![Recipe {
                tool: ToolId::parse(tool).unwrap(),
                kind,
                manager,
                dependencies: vec![node, node_build],
                search_path: vec![state.clone()],
                rust_host: "fixture-host".into(),
                inventory: vec!["1.2.3".parse().unwrap(), "1.3.0".parse().unwrap()],
                resolved_inputs: BTreeMap::new(),
            }],
        };
        let fixture = Self {
            _temp: temp,
            state,
            profile,
            config,
        };
        fixture.write();
        fixture
    }
    fn write(&self) {
        std::fs::write(
            self.state.join("toolchains.toml"),
            toml::to_string(&self.config).unwrap(),
        )
        .unwrap();
        std::fs::set_permissions(
            self.state.join("toolchains.toml"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    fn load(&self) -> Result<Registry, String> {
        Registry::load(
            &self.state,
            &self.profile,
            Digest::of_bytes(b"checked actual worker"),
        )
    }
    fn frozen(&self, constraint: &str, source: &[u8]) -> FrozenToolchains {
        let scope = Scope::project("");
        FrozenToolchains::freeze(
            Digest::of_bytes(source),
            Digest::of_bytes(b"different parent profile"),
            scope.clone(),
            &[Declaration {
                tool: self.config.recipes[0].tool.clone(),
                constraint: Constraint::parse(constraint).unwrap(),
                scope,
                location: Location {
                    path: "captured".into(),
                    first_line: 1,
                    last_line: 1,
                },
            }],
            &[],
            &BTreeMap::new(),
            MatchPolicy::Exact,
        )
        .unwrap()
    }
}
#[test]
fn closed_recipes_use_private_exact_plans_without_discovery() {
    for (kind, tool) in [
        (AdapterKind::Nodenv, "node"),
        (AdapterKind::Rustup, "rust"),
        (AdapterKind::Mise, "python"),
        (AdapterKind::Fvm, "flutter"),
        (AdapterKind::Corepack, "pnpm"),
    ] {
        let f = Fixture::new(kind, tool);
        let registry = f.load().unwrap();
        let frozen = f.frozen("^1.2", b"source");
        let request = registry
            .request(&frozen, &f.config.recipes[0].tool, None)
            .unwrap();
        assert_eq!(request.evidence.concrete.to_string(), "1.3.0");
        assert_eq!(request.profile_definition, *f.profile.definition_digest());
        assert_ne!(
            request.profile_definition,
            request.frozen.profile_definition
        );
        assert_eq!(request.frozen.source_manifest, frozen.source_manifest);
        assert_eq!(
            request.base_profile,
            Digest::of_bytes(b"checked actual worker")
        );
        assert_eq!(registry.detect(&request).unwrap(), Availability::Missing);
        assert!(!f.state.join("manager-ran").exists());
        assert_eq!(
            std::fs::read_dir(f.state.join("toolchains"))
                .unwrap()
                .count(),
            0
        );
        let other = registry
            .request(&f.frozen("^1.2", b"another source"), &request.tool, None)
            .unwrap();
        assert_eq!(request.expected_plan, other.expected_plan);
        assert_ne!(request.evidence.contract, other.evidence.contract);
    }
}
#[test]
fn aliases_need_explicit_authority_and_parent_selection_is_preserved() {
    let mut f = Fixture::new(AdapterKind::Nodenv, "node");
    let tool = f.config.recipes[0].tool.clone();
    let frozen = f.frozen("lts/*", b"source");
    assert_eq!(
        f.load().unwrap().request(&frozen, &tool, None).unwrap_err(),
        Unavailable::ResolveRequired
    );
    f.config.recipes[0]
        .resolved_inputs
        .insert("lts/*".into(), "1.2.3".parse().unwrap());
    f.write();
    let registry = f.load().unwrap();
    let local = registry.request(&frozen, &tool, None).unwrap();
    let parent = ResolutionEvidence {
        contract: frozen.digest(),
        tool: tool.clone(),
        concrete: "1.3.0".parse().unwrap(),
        catalog: Digest::of_bytes(b"parent catalog"),
        resolved_inputs: [("lts/*".into(), "1.3.0".parse().unwrap())].into(),
    };
    let selected = adapters::resolve(&frozen, &parent).unwrap();
    let request = registry.request(&selected, &tool, Some(&parent)).unwrap();
    assert_eq!(request.frozen, selected);
    assert_eq!(request.evidence.digest(), parent.digest());
    assert_ne!(local.evidence.digest(), parent.digest());
    assert_eq!(
        registry.request(&selected, &tool, None).unwrap_err(),
        Unavailable::ResolveRequired
    );
    assert!(registry
        .request(&f.frozen("lts/*", b"other source"), &tool, Some(&parent))
        .is_err());
    let mut broken = request.clone();
    broken.base_profile = Digest::of_bytes(b"wire supplied");
    assert!(registry.detect(&broken).is_err());
    let mut outside = parent.clone();
    outside.concrete = "2.0.0".parse().unwrap();
    outside
        .resolved_inputs
        .insert("lts/*".into(), outside.concrete.clone());
    let selected = adapters::resolve(&frozen, &outside).unwrap();
    assert_eq!(
        registry
            .request(&selected, &tool, Some(&outside))
            .unwrap_err(),
        Unavailable::NotInInventory
    );
}
#[test]
fn snapshot_does_not_reread_config_but_host_drift_fails_closed() {
    let mut f = Fixture::new(AdapterKind::Nodenv, "node");
    let registry = f.load().unwrap();
    let original = registry.configuration_digest().unwrap().clone();
    f.config.recipes[0].inventory = vec!["2.0.0".parse().unwrap()];
    f.write();
    let frozen = f.frozen("1.2.3", b"source");
    let tool = &f.config.recipes[0].tool;
    assert!(registry.request(&frozen, tool, None).is_ok());
    let replacement = f.load().unwrap();
    assert_ne!(&original, replacement.configuration_digest().unwrap());
    assert_eq!(
        replacement.request(&frozen, tool, None).unwrap_err(),
        Unavailable::NotInInventory
    );
    std::fs::write(&f.config.recipes[0].manager, b"changed").unwrap();
    assert!(registry.request(&frozen, tool, None).is_err());
}
#[test]
fn configuration_is_strict_private_bounded_and_profile_bound() {
    let mut f = Fixture::new(AdapterKind::Nodenv, "node");
    let path = f.state.join("toolchains.toml");
    let original = std::fs::read(&path).unwrap();
    for text in [
        String::from_utf8(original.clone()).unwrap() + "\nextra='shell'\n",
        "schema_version=2".into(),
    ] {
        std::fs::write(&path, text).unwrap();
        assert!(f.load().is_err());
    }
    f.write();
    f.config.active_profile = "other".into();
    f.write();
    assert!(f.load().is_err());
    f.config.active_profile = f.profile.name().into();
    f.config.profile_definition = Digest::of_bytes(b"parent definition");
    f.write();
    assert!(f.load().is_err());
    f.config.profile_definition = f.profile.definition_digest().clone();
    f.config.recipes.push(f.config.recipes[0].clone());
    f.write();
    assert!(f.load().is_err());
    f.config.recipes.pop();
    f.write();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    assert!(f.load().is_err());
    f.write();
    let hard = f.state.join("hard");
    std::fs::hard_link(&path, &hard).unwrap();
    assert!(f.load().is_err());
    std::fs::remove_file(hard).unwrap();
    std::fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink(f.state.join("profiles.toml"), &path).unwrap();
    assert!(f.load().is_err());
    std::fs::remove_file(&path).unwrap();
    let registry = f.load().unwrap();
    assert_eq!(
        registry
            .request(
                &f.frozen("1.2.3", b"source"),
                &f.config.recipes[0].tool,
                None
            )
            .unwrap_err(),
        Unavailable::Unconfigured
    );
    f.write();
    std::fs::write(&path, vec![b' '; MAX_CONFIG as usize + 1]).unwrap();
    assert!(f.load().is_err());
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(f.load().is_err());
}
#[test]
fn invalid_host_paths_limits_and_recipe_pairs_are_rejected() {
    let mut f = Fixture::new(AdapterKind::Rustup, "rust");
    let initial = f.config.recipes[0].clone();
    let mut variants = vec![];
    let link = f.state.join("manager-link");
    std::os::unix::fs::symlink(&initial.manager, &link).unwrap();
    let mut r = initial.clone();
    r.manager = link;
    variants.push(r);
    let mut r = initial.clone();
    r.manager = f.state.join("toolchains/../manager");
    variants.push(r);
    let mut r = initial.clone();
    r.manager = f.state.join("toolchains");
    variants.push(r);
    let mut r = initial.clone();
    r.rust_host = "".into();
    variants.push(r);
    let mut r = initial.clone();
    r.manager = PathBuf::from("relative");
    variants.push(r);
    let mut r = initial.clone();
    r.search_path = vec![f.state.join("manager")];
    variants.push(r);
    let mut r = initial.clone();
    r.inventory = vec!["1.2.3".parse().unwrap(); 257];
    variants.push(r);
    let mut r = initial.clone();
    r.kind = AdapterKind::Fvm;
    variants.push(r);
    let mut r = initial.clone();
    r.dependencies = vec![r.manager.clone(); 33];
    variants.push(r);
    let mut r = initial.clone();
    r.resolved_inputs
        .insert("lts/*".into(), "9.0.0".parse().unwrap());
    variants.push(r);
    for recipe in variants {
        f.config.recipes = vec![recipe];
        f.write();
        assert!(f.load().is_err());
    }
    f.config.recipes = vec![initial; 33];
    f.write();
    assert!(f.load().is_err());
}

/// A Rust host triple with an underscore, such as the one belt derives on
/// x86_64 Linux, is a valid recipe host.
#[test]
fn an_x86_64_rust_host_with_an_underscore_is_accepted() {
    let mut f = Fixture::new(AdapterKind::Rustup, "rust");
    f.config.recipes[0].rust_host = "x86_64-unknown-linux-gnu".into();
    f.write();
    f.load().unwrap();
}

#[test]
fn negative_outcomes_and_frozen_authority_are_distinct() {
    let f = Fixture::new(AdapterKind::Nodenv, "node");
    let registry = f.load().unwrap();
    let tool = f.config.recipes[0].tool.clone();
    let frozen = f.frozen("1.2.3", b"source");
    assert_eq!(
        registry
            .request(&frozen, &ToolId::parse("python").unwrap(), None)
            .unwrap_err(),
        Unavailable::Unsupported
    );
    assert_eq!(
        registry
            .request(&frozen, &ToolId::parse("xcode").unwrap(), None)
            .unwrap_err(),
        Unavailable::ManualRequired("install_xcode_and_accept_license_manually")
    );
    for expression in ["${{ matrix.node }}", "lts/*"] {
        assert_eq!(
            registry
                .request(&f.frozen(expression, b"source"), &tool, None)
                .unwrap_err(),
            Unavailable::ResolveRequired
        );
    }
    let request = registry.request(&frozen, &tool, None).unwrap();
    let mut evidence = request.evidence.clone();
    evidence.catalog = Digest::of_bytes(b"different authority");
    assert!(registry
        .request(&request.frozen, &tool, Some(&evidence))
        .is_err());
    let mut changed = request.frozen.clone();
    changed.source_manifest = Digest::of_bytes(b"different source");
    assert!(registry
        .request(&changed, &tool, Some(&request.evidence))
        .is_err());
    assert!(registry
        .request(&frozen, &tool, Some(&request.evidence))
        .is_err());
}

#[test]
fn static_expression_mapping_cannot_select_a_matrix_leg() {
    let mut f = Fixture::new(AdapterKind::Nodenv, "node");
    let expression = "${{ matrix.node }}";
    f.config.recipes[0]
        .resolved_inputs
        .insert(expression.into(), "1.2.3".parse().unwrap());
    f.write();
    let registry = f.load().unwrap();
    let tool = f.config.recipes[0].tool.clone();
    let frozen = f.frozen(expression, b"same captured workflow");
    assert_eq!(
        registry.request(&frozen, &tool, None).unwrap_err(),
        Unavailable::ResolveRequired
    );
    let mut plans = vec![];
    for version in ["1.2.3", "1.3.0"] {
        let concrete: Version = version.parse().unwrap();
        let evidence = ResolutionEvidence {
            contract: frozen.digest(),
            tool: tool.clone(),
            concrete: concrete.clone(),
            catalog: Digest::of_bytes(version.as_bytes()),
            resolved_inputs: [(expression.into(), concrete)].into(),
        };
        let selected = adapters::resolve(&frozen, &evidence).unwrap();
        let request = registry.request(&selected, &tool, Some(&evidence)).unwrap();
        assert_eq!(request.evidence.digest(), evidence.digest());
        plans.push(request.expected_plan);
    }
    assert_ne!(plans[0], plans[1]);
    let mut version_file = frozen.clone();
    version_file.requirements[0].constraints =
        vec![Constraint::VersionFileExpression(expression.into())];
    assert_eq!(
        registry.request(&version_file, &tool, None).unwrap_err(),
        Unavailable::ResolveRequired
    );
}

#[test]
fn baseline_only_contract_requires_base_observation_check_not_installation() {
    let f = Fixture::new(AdapterKind::Nodenv, "node");
    let registry = f.load().unwrap();
    let tool = f.config.recipes[0].tool.clone();
    let frozen = FrozenToolchains::freeze(
        Digest::of_bytes(b"source"),
        Digest::of_bytes(b"parent"),
        Scope::project(""),
        &[],
        &[(
            tool.clone(),
            Location {
                path: "workflow".into(),
                first_line: 1,
                last_line: 1,
            },
        )],
        &[(
            tool.clone(),
            crate::toolchain::versions::VersionObservation::parse("1.2.3"),
        )]
        .into(),
        MatchPolicy::Exact,
    )
    .unwrap();
    assert!(frozen.validate().is_ok());
    assert_eq!(
        registry.request(&frozen, &tool, None).unwrap_err(),
        Unavailable::BaselineCheckRequired
    );
}

#[test]
fn multi_tool_callers_complete_resolution_before_building_install_requests() {
    let mut f = Fixture::new(AdapterKind::Nodenv, "node");
    let node = f.config.recipes[0].tool.clone();
    let rust = ToolId::parse("rust").unwrap();
    let mut recipe = f.config.recipes[0].clone();
    recipe.kind = AdapterKind::Rustup;
    recipe.tool = rust.clone();
    f.config.recipes.push(recipe);
    f.write();
    let registry = f.load().unwrap();
    let scope = Scope::project("");
    let declarations: Vec<_> = [node.clone(), rust.clone()]
        .into_iter()
        .map(|tool| Declaration {
            tool,
            constraint: Constraint::parse("^1.2").unwrap(),
            scope: scope.clone(),
            location: Location {
                path: "captured".into(),
                first_line: 1,
                last_line: 1,
            },
        })
        .collect();
    let initial = FrozenToolchains::freeze(
        Digest::of_bytes(b"source"),
        Digest::of_bytes(b"parent"),
        scope,
        &declarations,
        &[],
        &BTreeMap::new(),
        MatchPolicy::Exact,
    )
    .unwrap();
    // These are resolution intermediates, never submitted to Setups.
    let node_intermediate = registry.request(&initial, &node, None).unwrap();
    let rust_intermediate = registry
        .request(&node_intermediate.frozen, &rust, None)
        .unwrap();
    let complete = &rust_intermediate.frozen;
    assert!(complete.is_resolved());
    let node_final = registry
        .request(complete, &node, Some(&node_intermediate.evidence))
        .unwrap();
    let rust_final = registry
        .request(complete, &rust, Some(&rust_intermediate.evidence))
        .unwrap();
    assert_eq!(node_final.frozen, rust_final.frozen);
    assert_eq!(&node_final.frozen, complete);
    assert_eq!(
        node_final.evidence.digest(),
        node_intermediate.evidence.digest()
    );
    assert_eq!(node_final.expected_plan, node_intermediate.expected_plan);
    assert_ne!(node_final.digest(), node_intermediate.digest());
}

#[test]
fn preparation_probe_request_uses_actual_plan_with_bounded_read_only_identity() {
    let f = Fixture::new(AdapterKind::Nodenv, "node");
    let registry = f.load().unwrap();
    let tool = ToolId::parse("node").unwrap();
    let request = registry
        .request(&f.frozen("1.2.3", b"source"), &tool, None)
        .unwrap();
    let probed = registry
        .probe_request(
            &request.frozen,
            &tool,
            &request.evidence,
            &adapters::IdentityReadBudget::probe(),
        )
        .unwrap();
    assert_eq!(probed.digest(), request.digest());
    assert_eq!(probed.expected_plan, request.expected_plan);
    let changed = registry
        .request(&f.frozen("1.3.0", b"source"), &tool, None)
        .unwrap();
    let changed_probe = registry
        .probe_request(
            &changed.frozen,
            &tool,
            &changed.evidence,
            &adapters::IdentityReadBudget::probe(),
        )
        .unwrap();
    assert_eq!(changed.expected_plan, changed_probe.expected_plan);
    assert_ne!(changed.expected_plan, request.expected_plan);
    assert!(!f.state.join("manager-ran").exists());
    std::fs::remove_dir(f.state.join("toolchains")).unwrap();
    assert!(registry
        .probe_request(
            &request.frozen,
            &tool,
            &request.evidence,
            &adapters::IdentityReadBudget::probe()
        )
        .is_err());
    assert!(!f.state.join("toolchains").exists());
}
#[test]
fn preparation_probe_request_budget_and_replaced_manager_fail_closed() {
    let f = Fixture::new(AdapterKind::Nodenv, "node");
    let tool = ToolId::parse("node").unwrap();
    let registry = f.load().unwrap();
    let request = registry
        .request(&f.frozen("1.2.3", b"source"), &tool, None)
        .unwrap();
    std::fs::write(&f.config.recipes[0].manager, vec![b'x'; 1024 * 1024 + 1]).unwrap();
    assert!(registry
        .probe_request(
            &request.frozen,
            &tool,
            &request.evidence,
            &adapters::IdentityReadBudget::probe()
        )
        .is_err());
    assert!(!f.state.join("manager-ran").exists());
}

struct Populate(adapters::InstallPlan);
impl adapters::AdmittedExecutor for Populate {
    fn execute(
        &mut self,
        _: &adapters::CommandSpec,
    ) -> Result<adapters::CommandOutput, &'static str> {
        for (_, probe) in self.0.probes() {
            std::fs::create_dir_all(probe.program.parent().unwrap()).unwrap();
            std::fs::write(&probe.program, b"private fake executable").unwrap();
            std::fs::set_permissions(&probe.program, std::fs::Permissions::from_mode(0o700))
                .unwrap();
        }
        Ok(adapters::CommandOutput {
            success: true,
            stdout: b"1.2.3".to_vec(),
        })
    }
}

#[test]
fn installed_inventory_lists_the_authorized_versions_and_the_ones_present() {
    let f = Fixture::new(AdapterKind::Nodenv, "node");
    let registry = f.load().unwrap();
    let tool = f.config.recipes[0].tool.clone();
    let before = registry.installed_inventory();
    assert_eq!(
        before["node"],
        InstalledInventory {
            inventory: vec!["1.2.3".into(), "1.3.0".into()],
            installed: vec![],
        }
    );
    let request = registry
        .request(&f.frozen("1.2.3", b"source"), &tool, None)
        .unwrap();
    let plan = request.plan(&f.state.join("toolchains")).unwrap();
    adapters::install_admitted(
        &plan,
        &f.state.join("toolchains"),
        &mut Populate(plan.clone()),
    )
    .unwrap();
    let after = registry.installed_inventory();
    assert_eq!(after["node"].installed, ["1.2.3"]);
    assert_eq!(after["node"].inventory.len(), 2);
}

#[test]
fn installed_inventory_is_empty_without_recipes() {
    let f = Fixture::new(AdapterKind::Nodenv, "node");
    std::fs::remove_file(f.state.join("toolchains.toml")).unwrap();
    assert!(f.load().unwrap().installed_inventory().is_empty());
}

#[test]
fn a_warm_up_request_is_the_install_an_attempt_pinning_the_version_gets() {
    let f = Fixture::new(AdapterKind::Nodenv, "node");
    let registry = f.load().unwrap();
    let tool = f.config.recipes[0].tool.clone();
    let warm = registry
        .inventory_request(&tool, &"1.2.3".parse().unwrap())
        .unwrap();
    // Another source and another parent profile: the same plan, so the same
    // singleflight key and the same private location.
    let attempt = registry
        .request(&f.frozen("1.2.3", b"some project"), &tool, None)
        .unwrap();
    assert_eq!(warm.expected_plan, attempt.expected_plan);
    assert_ne!(warm.digest(), attempt.digest());
    let other = registry
        .inventory_request(&tool, &"1.3.0".parse().unwrap())
        .unwrap();
    assert_ne!(other.expected_plan, warm.expected_plan);
    // Only what the operator authorized.
    assert_eq!(
        registry
            .inventory_request(&tool, &"9.9.9".parse().unwrap())
            .unwrap_err(),
        Unavailable::NotInInventory
    );
    assert_eq!(
        registry
            .inventory_request(&ToolId::parse("rust").unwrap(), &"1.2.3".parse().unwrap())
            .unwrap_err(),
        Unavailable::Unsupported
    );
}

#[test]
fn only_the_lack_of_a_managed_install_leaves_room_for_a_native_tool() {
    for open in [
        Unavailable::Unconfigured,
        Unavailable::Unsupported,
        Unavailable::NotInInventory,
        Unavailable::ManualRequired("xcode"),
    ] {
        assert!(open.allows_native(), "{open:?}");
    }
    for closed in [
        Unavailable::ResolveRequired,
        Unavailable::BaselineCheckRequired,
        Unavailable::Invalid("parent_resolution_mismatch"),
    ] {
        assert!(!closed.allows_native(), "{closed:?}");
    }
}

/// A tool only a person can install (Xcode) follows the one rule with a
/// registry configured too: the profile's own tool at exactly the selected
/// version serves the selection, and any other version leaves the refusal
/// that names the manual step.
#[test]
fn a_manual_tool_is_served_by_an_exact_native_match_with_a_registry_present() {
    use crate::toolchain::capability::ToolObservation;
    use crate::toolchain::contract::{native_tool, FrozenBundle};
    let mut f = Fixture::new(AdapterKind::Nodenv, "node");
    let registry = f.load().unwrap();
    f.config.recipes[0].tool = ToolId::parse("xcode").unwrap();
    let xcode = f.config.recipes[0].tool.clone();
    let bundle = FrozenBundle::seal_exact(f.frozen("16.2.0", b"source")).unwrap();
    let refused = registry
        .request(&bundle.frozen, &xcode, Some(&bundle.evidence[0]))
        .unwrap_err();
    assert_eq!(
        refused,
        Unavailable::ManualRequired("install_xcode_and_accept_license_manually")
    );
    assert!(refused.allows_native());
    let report = |version: &str| {
        let mut report = f.profile.report();
        report.tools.insert(
            "xcode".into(),
            ToolObservation::Available {
                version: version.into(),
                identity: Digest::of_bytes(b"xcodebuild"),
            },
        );
        report
    };
    let native = native_tool(&bundle.frozen, &xcode, &report("16.2")).unwrap();
    assert_eq!(native.version.to_string(), "16.2.0");
    assert_eq!(native_tool(&bundle.frozen, &xcode, &report("16.1")), None);
}

/// A fake `mise` in the profile PATH (the fixture's only directory) that
/// records its arguments and environment, and changes nothing else.
fn fake_mise(f: &Fixture) -> PathBuf {
    let mise = f.state.join("mise");
    std::fs::write(
        &mise,
        format!(
            "#!/bin/sh\necho \"$@\" > '{0}/mise-args'\n{{\necho \"MISE_DATA_DIR=$MISE_DATA_DIR\"\necho \"MISE_CONFIG_DIR=$MISE_CONFIG_DIR\"\necho \"MISE_STATE_DIR=$MISE_STATE_DIR\"\necho \"MISE_CACHE_DIR=$MISE_CACHE_DIR\"\necho \"MISE_TMP_DIR=$MISE_TMP_DIR\"\necho \"HOME=$HOME\"\necho \"MISE_NO_CONFIG=$MISE_NO_CONFIG\"\n}} > '{0}/mise-env'\nexit 0\n",
            f.state.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&mise, std::fs::Permissions::from_mode(0o700)).unwrap();
    mise
}

/// With no configuration, the user's own mise installs an exact version the
/// contract already selected, into belt's private root (spec 22.1): its
/// data, config, state, cache and tmp directories are all under
/// `state/toolchains`, so the user's own mise data is never written. It
/// never chooses a version, and the registry's own request does not take it.
#[test]
fn the_users_mise_installs_an_exact_selected_version_into_the_private_root() {
    let f = Fixture::new(AdapterKind::Mise, "node");
    std::fs::remove_file(f.state.join("toolchains.toml")).unwrap();
    let mise = fake_mise(&f);
    let registry = f.load().unwrap();
    let tool = ToolId::parse("node").unwrap();
    assert_eq!(registry.installer("node"), Some(mise.as_path()));
    assert!(registry.can_install("python") && !registry.can_install("flutter"));
    let bundle =
        crate::toolchain::contract::FrozenBundle::seal_exact(f.frozen("1.2.3", b"source")).unwrap();
    let evidence = &bundle.evidence[0];
    // The registry's own request leaves room for a native tool first.
    let refused = registry
        .request(&bundle.frozen, &tool, Some(evidence))
        .unwrap_err();
    assert!(refused.allows_native(), "{refused:?}");
    // An installer never resolves a range.
    assert!(registry
        .request(&f.frozen("^1.2", b"source"), &tool, None)
        .is_err());
    let request = registry
        .install_request(&bundle.frozen, &tool, evidence)
        .unwrap();
    assert_eq!(request.kind, AdapterKind::Mise);
    assert_eq!(registry.detect(&request).unwrap(), Availability::Missing);
    let plan = request.plan(&f.state.join("toolchains")).unwrap();
    let command = &plan.commands()[0];
    assert_eq!(command.program, mise);
    assert_eq!(command.argv[..2], ["install-into", "node@1.2.3"]);
    // The installer creates its working directory; here the test does.
    std::fs::create_dir_all(&command.cwd).unwrap();
    let status = std::process::Command::new(&command.program)
        .args(&command.argv)
        .env_clear()
        .envs(&command.env)
        .current_dir(&command.cwd)
        .status()
        .unwrap();
    assert!(status.success());
    let env = std::fs::read_to_string(f.state.join("mise-env")).unwrap();
    let private = f.state.join("toolchains");
    for key in [
        "MISE_DATA_DIR",
        "MISE_CONFIG_DIR",
        "MISE_STATE_DIR",
        "MISE_CACHE_DIR",
        "MISE_TMP_DIR",
        "HOME",
    ] {
        let line = env
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{key}=")))
            .unwrap_or_else(|| panic!("{key} unset: {env}"));
        assert!(
            Path::new(line).starts_with(&private),
            "{key}={line} is outside the private root"
        );
    }
    assert!(env.contains("MISE_NO_CONFIG=1"), "{env}");
}

/// A recipe for a tool leaves no room for the user's installer for that
/// tool: the operator's inventory governs it. Other tools still get one.
#[test]
fn a_recipe_for_the_tool_leaves_no_room_for_the_users_installer() {
    let f = Fixture::new(AdapterKind::Mise, "node");
    fake_mise(&f);
    let registry = f.load().unwrap();
    assert_eq!(registry.installer("node"), None);
    assert!(registry.installer("python").is_some());
    assert!(registry.can_install("node"));
}

/// An installer is taken by its own name only: a `rustup` that is a link to
/// a file with another name is not taken (rustup and its proxies act by
/// that name), and one that is a link to a file named `rustup` is taken
/// through the link.
#[test]
fn an_installer_is_found_by_its_own_name_only() {
    let t = crate::test_tmp::tempdir().unwrap();
    let base = std::fs::canonicalize(t.path()).unwrap();
    let (bin, real) = (base.join("bin"), base.join("real"));
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&real).unwrap();
    for name in ["rustup", "rustup-init"] {
        std::fs::write(real.join(name), "#!/bin/sh\nexit 91\n").unwrap();
        std::fs::set_permissions(real.join(name), std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    std::os::unix::fs::symlink(real.join("rustup-init"), bin.join("rustup")).unwrap();
    let dirs = [bin.clone()];
    assert_eq!(find_installer(&dirs, "rustup"), None);
    std::fs::remove_file(bin.join("rustup")).unwrap();
    std::os::unix::fs::symlink(real.join("rustup"), bin.join("rustup")).unwrap();
    assert_eq!(find_installer(&dirs, "rustup"), Some(real.join("rustup")));
    assert_eq!(find_installer(&dirs, "mise"), None);
}

/// The user's own rustup installs a missing exact Rust toolchain for this
/// host with RUSTUP_HOME and CARGO_HOME under belt's private root, never the
/// user's `~/.rustup` (spec 22.1). Nothing runs while planning.
#[test]
fn the_users_rustup_installs_an_exact_toolchain_with_a_private_rustup_home() {
    let f = Fixture::new(AdapterKind::Rustup, "rust");
    std::fs::remove_file(f.state.join("toolchains.toml")).unwrap();
    let rustup = f.state.join("rustup");
    std::fs::copy(f.state.join("manager"), &rustup).unwrap();
    let registry = f.load().unwrap();
    let tool = ToolId::parse("rust").unwrap();
    assert_eq!(registry.installer("rust"), Some(rustup.as_path()));
    let bundle =
        crate::toolchain::contract::FrozenBundle::seal_exact(f.frozen("1.2.3", b"source")).unwrap();
    let request = registry
        .install_request(&bundle.frozen, &tool, &bundle.evidence[0])
        .unwrap();
    let plan = request.plan(&f.state.join("toolchains")).unwrap();
    let command = &plan.commands()[0];
    let host = crate::toolchain::profile::rustup_host().unwrap();
    assert_eq!(command.program, rustup);
    assert_eq!(
        command.argv[..3],
        ["toolchain", "install", &format!("1.2.3-{host}")]
    );
    for key in ["RUSTUP_HOME", "CARGO_HOME"] {
        assert!(
            Path::new(&command.env[key]).starts_with(f.state.join("toolchains")),
            "{key}={}",
            command.env[key]
        );
    }
    assert!(!f.state.join("manager-ran").exists());
}

/// The user's mise lists the versions it can install with nothing of the
/// user's: no configuration, hooks or environment, and every mise directory
/// in belt's own listing directory (spec 22.1). Nothing runs.
#[test]
fn the_users_mise_lists_versions_in_belts_own_directory() {
    let f = Fixture::new(AdapterKind::Mise, "node");
    std::fs::remove_file(f.state.join("toolchains.toml")).unwrap();
    let mise = fake_mise(&f);
    let registry = f.load().unwrap();
    let node = ToolId::parse("node").unwrap();
    let command = registry.listing_command(&node).unwrap();
    assert_eq!(command.program, mise);
    assert_eq!(command.argv, ["ls-remote", "node"]);
    let dir = f.state.join("toolchain-listing");
    assert_eq!(registry.listing_dir(), dir);
    assert_eq!(command.cwd, dir.join("tmp"));
    for key in [
        "HOME",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "XDG_DATA_HOME",
        "TMPDIR",
        "MISE_DATA_DIR",
        "MISE_CONFIG_DIR",
        "MISE_STATE_DIR",
        "MISE_CACHE_DIR",
        "MISE_TMP_DIR",
    ] {
        assert!(
            Path::new(&command.env[key]).starts_with(&dir),
            "{key}={}",
            command.env[key]
        );
    }
    for key in ["MISE_NO_CONFIG", "MISE_NO_HOOKS", "MISE_NO_ENV", "CI"] {
        assert_eq!(command.env[key], "1", "{key}");
    }
    assert_eq!(command.env["MISE_AUTO_INSTALL"], "false");
    assert_eq!(command.env["PATH"], f.state.to_str().unwrap());
    assert_eq!(command.env.len(), 16);
    assert!(registry
        .listing_command(&ToolId::parse("flutter").unwrap())
        .is_none());
    assert!(!f.state.join("mise-args").exists());
}

/// A recipe's manager is not a listing: only the user's own mise lists.
#[test]
fn a_recipe_lists_nothing() {
    let f = Fixture::new(AdapterKind::Mise, "node");
    fake_mise(&f);
    let registry = f.load().unwrap();
    assert!(registry
        .listing_command(&ToolId::parse("node").unwrap())
        .is_none());
    assert!(registry
        .listing_command(&ToolId::parse("python").unwrap())
        .is_some());
}

struct PopulateAt(adapters::InstallPlan, String);
impl adapters::AdmittedExecutor for PopulateAt {
    fn execute(
        &mut self,
        command: &adapters::CommandSpec,
    ) -> Result<adapters::CommandOutput, &'static str> {
        Populate(self.0.clone()).execute(command)?;
        Ok(adapters::CommandOutput {
            success: true,
            stdout: self.1.clone().into_bytes(),
        })
    }
}

/// What the user's mise installed into belt's private root is found again
/// by its receipt, highest first, with no restart and nothing run (spec
/// 22.1); a sync's install of a version is the one an attempt pinning it
/// gets.
#[test]
fn what_the_users_mise_installed_is_found_by_its_receipt() {
    let f = Fixture::new(AdapterKind::Mise, "node");
    std::fs::remove_file(f.state.join("toolchains.toml")).unwrap();
    fake_mise(&f);
    let registry = f.load().unwrap();
    let node = ToolId::parse("node").unwrap();
    let toolchains = f.state.join("toolchains");
    assert!(registry.installer_receipted(&node).is_empty());
    for version in ["1.2.3", "1.3.0"] {
        let request = registry
            .installer_request(&node, &version.parse().unwrap())
            .unwrap();
        let plan = request.plan(&toolchains).unwrap();
        adapters::install_admitted(
            &plan,
            &toolchains,
            &mut PopulateAt(plan.clone(), version.into()),
        )
        .unwrap();
    }
    // A root of something else is not taken.
    std::fs::create_dir(toolchains.join("a".repeat(64))).unwrap();
    std::fs::write(
        toolchains.join("a".repeat(64)).join("receipt.json"),
        br#"{"schema":1,"version":"9.9.9"}"#,
    )
    .unwrap();
    assert_eq!(
        registry.installer_receipted(&node),
        [
            "1.3.0".parse::<Version>().unwrap(),
            "1.2.3".parse().unwrap()
        ]
    );
    assert!(registry
        .installer_receipted(&ToolId::parse("python").unwrap())
        .is_empty());
    let bundle =
        crate::toolchain::contract::FrozenBundle::seal_exact(f.frozen("1.2.3", b"some project"))
            .unwrap();
    let attempt = registry
        .install_request(&bundle.frozen, &node, &bundle.evidence[0])
        .unwrap();
    let synced = registry
        .installer_request(&node, &"1.2.3".parse().unwrap())
        .unwrap();
    assert_eq!(attempt.expected_plan, synced.expected_plan);
    assert!(matches!(
        registry.detect(&synced).unwrap(),
        Availability::Installed(_)
    ));
    assert!(!f.state.join("mise-args").exists());
}
