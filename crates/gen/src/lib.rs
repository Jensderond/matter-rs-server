//! Build-time cluster metadata from the CSA .matter IDL (vendored V1.6.0.0), plus
//! the vendor-specific clusters of idl/vendor-clusters.matter.
//! Used for: device_command name->id, name-based JSON for command responses
//! and events, and TLV type hints for JSON->TLV encoding.

#[derive(Debug)]
pub struct Cluster {
    pub code: u32,
    pub name: &'static str,
    pub attributes: &'static [Attr],
    pub commands: &'static [Cmd],
    pub structs: &'static [Struct],
    pub events: &'static [Event],
}

#[derive(Debug)]
pub struct Attr { pub code: u32, pub name: &'static str, pub ty: &'static str, pub is_list: bool }
#[derive(Debug)]
pub struct Cmd { pub code: u32, pub name: &'static str, pub input: Option<&'static str>, pub output: Option<&'static str>, pub is_timed: bool }
#[derive(Debug)]
pub struct Struct { pub name: &'static str, pub fields: &'static [Field] }
#[derive(Debug)]
pub struct Field { pub code: u32, pub name: &'static str, pub ty: &'static str, pub is_list: bool,
    /// Fewest and most entries of a list, for the few vendor lists that state it.
    pub items: Option<(usize, usize)>,
    pub optional: bool, pub nullable: bool }
#[derive(Debug)]
pub struct Event { pub code: u32, pub name: &'static str, pub fields: &'static [Field] }

// defines: static CLUSTERS: &[Cluster] (sorted by code), static GLOBAL_STRUCTS: &[Struct]
include!(concat!(env!("OUT_DIR"), "/tables.rs"));

/// Look up a cluster by its Matter cluster id.
pub fn cluster(code: u32) -> Option<&'static Cluster> {
    CLUSTERS.binary_search_by_key(&code, |c| c.code).ok().map(|i| &CLUSTERS[i])
}

impl Cluster {
    pub fn find_command_ci(&self, name: &str) -> Option<&'static Cmd> {
        self.commands.iter().find(|c| c.name.eq_ignore_ascii_case(name))
    }
    /// The cluster's own struct of that name, else the IDL-wide one: types like
    /// SemanticTagStruct are declared once, outside every cluster.
    pub fn find_struct(&self, name: &str) -> Option<&'static Struct> {
        self.structs.iter().chain(GLOBAL_STRUCTS).find(|s| s.name == name)
    }
    pub fn attr(&self, code: u32) -> Option<&'static Attr> {
        self.attributes.iter().find(|a| a.code == code)
    }
    pub fn event(&self, code: u32) -> Option<&'static Event> {
        self.events.iter().find(|e| e.code == code)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `cluster()`'s `binary_search_by_key` is only correct on a table that is
    /// strictly ascending by code (which also rules out duplicate clusters).
    /// `build.rs` sorts, so this holds today — the test makes it a property rather
    /// than a coincidence, the way `vendors::table_is_strictly_ascending_by_id`
    /// does for the other generated table.
    #[test]
    fn table_is_strictly_ascending_by_code() {
        assert!(
            CLUSTERS.windows(2).all(|w| w[0].code < w[1].code),
            "CLUSTERS must be strictly ascending by code (also rules out duplicates)"
        );
    }

    /// The generated tables against a line count over the IDL that shares no code
    /// with build.rs, which drops whatever it fails to recognize without a word.
    #[test]
    fn nothing_in_the_idl_is_dropped() {
        let idl = concat!(
            include_str!("../idl/controller-clusters-V1.6.0.0.matter"),
            include_str!("../idl/vendor-clusters.matter")
        );
        let (mut clusters, mut attrs, mut cmds, mut structs, mut events, mut fields) = (0, 0, 0, 0, 0, 0);
        let mut in_fields = false;
        for line in idl.lines().map(str::trim) {
            // The keyword, if any, comes before the name: only look there.
            let decl = line.split(['=', '(', '{']).next().unwrap();
            let has = |kw: &str| decl.split(' ').any(|w| w == kw);
            if line.starts_with('/') || line.starts_with('*') {
                continue;
            } else if line.ends_with('{') {
                clusters += (has("cluster") && !has("extend")) as usize;
                structs += has("struct") as usize;
                // "event access(read: administer) Name = N {" still has it up front.
                events += has("event") as usize;
                in_fields = has("struct") || has("event");
            } else if line == "}" {
                in_fields = false;
            } else if line.ends_with(';') && line.contains(" = ") {
                attrs += has("attribute") as usize;
                cmds += has("command") as usize;
                fields += in_fields as usize;
            }
        }

        let per_cluster = |n: fn(&Cluster) -> usize| CLUSTERS.iter().map(n).sum::<usize>();
        let len = |ss: &[Struct]| ss.iter().map(|s| s.fields.len()).sum::<usize>();
        assert_eq!(CLUSTERS.len(), clusters);
        assert_eq!(per_cluster(|c| c.attributes.len()), attrs);
        assert_eq!(per_cluster(|c| c.commands.len()), cmds);
        assert_eq!(per_cluster(|c| c.structs.len()) + GLOBAL_STRUCTS.len(), structs);
        assert_eq!(per_cluster(|c| c.events.len()), events);
        assert_eq!(
            CLUSTERS.iter().map(|c| len(c.structs)).sum::<usize>()
                + per_cluster(|c| c.events.iter().map(|e| e.fields.len()).sum())
                + len(GLOBAL_STRUCTS),
            fields
        );
        assert!(clusters > 100 && fields > 1000, "the count itself must see the IDL");
    }

    #[test]
    fn attribute_list_survives_in_every_cluster() {
        // Its name contains the "attribute" keyword, which once split it away.
        // The vendor clusters leave the global attributes out.
        for c in CLUSTERS.iter().filter(|c| matches!(c.code >> 16, 0 | 0xFFF1) && c.code != 0x0B04) {
            let a = c.attr(65531).unwrap_or_else(|| panic!("{} lacks attributeList", c.name));
            assert_eq!((a.name, a.ty, a.is_list), ("attributeList", "attrib_id", true));
        }
    }

    #[test]
    fn vendor_clusters_resolve() {
        let eve = cluster(0x130A_FC01).expect("Eve");
        assert_eq!(eve.attr(0x130A_000A).map(|a| (a.name, a.ty)), Some(("watt", "single")));

        let heiman = cluster(0x120B_FC01).expect("Heiman");
        let siren = heiman.find_command_ci("sirenActivate").expect("SirenActivate");
        let input = heiman.find_struct(siren.input.unwrap()).unwrap();
        let fields: Vec<_> = input.fields.iter().map(|f| (f.code, f.name, f.ty)).collect();
        assert_eq!(fields, [(0, "sirenType", "int8u"), (1, "volume", "int8u"), (2, "duration", "int16u")]);

        let yeelight = cluster(0x1312_FC05).expect("Yeelight effects");
        let gif = yeelight.find_command_ci("sendGifDataFragment").unwrap();
        assert_eq!((gif.code, gif.output), (0x1312_000F, Some("SendGifDataFragmentResponse")));
        let config = yeelight.find_struct("YeelightEffectConfig").unwrap();
        let color = config.fields.iter().find(|f| f.name == "color").unwrap();
        assert_eq!((color.is_list, color.items), (true, Some((4, 4))));

        let aqara = cluster(0x115F_FC0C).expect("Aqara location");
        let location = aqara.event(0).unwrap().fields[0].ty;
        assert_eq!(aqara.find_struct(location).unwrap().fields.len(), 9);
    }

    #[test]
    fn vendor_attributes_extend_a_standard_cluster() {
        let covering = cluster(0x0102).unwrap();
        assert_eq!(covering.name, "WindowCovering");
        assert_eq!(covering.attr(0x1534_0004).unwrap().ty, "boolean");
        assert!(covering.attr(0).is_some() && covering.find_command_ci("upOrOpen").is_some());
        let thermostat = cluster(0x0201).unwrap();
        let list = thermostat.attr(0x1349_0010).unwrap();
        assert!(list.is_list && thermostat.find_struct(list.ty).is_some());
    }

    #[test]
    fn global_structs_resolve_from_any_cluster() {
        // Descriptor.tagList (29/4) is a list of the global SemanticTagStruct.
        let c = cluster(29).expect("Descriptor");
        assert_eq!(c.attr(4).unwrap().ty, "SemanticTagStruct");
        assert!(c.structs.iter().all(|s| s.name != "SemanticTagStruct"));
        let tag = c.find_struct("SemanticTagStruct").expect("global fallback");
        assert!(tag.fields.iter().any(|f| f.name == "namespaceID" && f.code == 1));
    }

    #[test]
    fn onoff_commands() {
        let c = cluster(6).expect("OnOff cluster");
        assert_eq!(c.name, "OnOff");
        let toggle = c.find_command_ci("toggle").expect("Toggle");
        assert_eq!(toggle.code, 2);
        assert_eq!(toggle.input, None);
        assert_eq!(toggle.output, None); // DefaultSuccess
    }

    #[test]
    fn level_control_input_struct_fields() {
        let c = cluster(8).expect("LevelControl");
        let mv = c.find_command_ci("moveToLevel").expect("MoveToLevel");
        let input = c.find_struct(mv.input.expect("has input")).expect("request struct");
        let level = input.fields.iter().find(|f| f.name == "level").unwrap();
        assert_eq!(level.code, 0);
        assert_eq!(level.ty, "int8u");
    }

    #[test]
    fn fields_carry_optional_and_nullable() {
        let field = |cl: u32, st: &str, name: &str| {
            let s = cluster(cl).unwrap().find_struct(st).unwrap();
            let f = s.fields.iter().find(|f| f.name == name).unwrap();
            (f.optional, f.nullable)
        };
        assert_eq!(field(257, "LockDoorRequest", "PINCode"), (true, false));
        assert_eq!(field(8, "MoveToLevelRequest", "transitionTime"), (false, true));
        assert_eq!(field(129, "OpenRequest", "openDuration"), (true, true));
        assert_eq!(field(8, "MoveToLevelRequest", "level"), (false, false));
        // "nullable fabric_sensitive ...": a qualifier in between must not hide it.
        assert_eq!(field(31, "AccessControlEntryStruct", "targets"), (false, true));
    }

    #[test]
    fn operational_credentials_response_struct() {
        let c = cluster(62).expect("OperationalCredentials");
        let rf = c.find_command_ci("removeFabric").expect("RemoveFabric");
        assert_eq!(rf.code, 10);
        let out = c.find_struct(rf.output.expect("NOCResponse")).unwrap();
        assert!(out.fields.iter().any(|f| f.name == "statusCode" && f.code == 0));
        assert!(out.fields.iter().any(|f| f.name == "fabricIndex" && f.code == 1));
    }

    #[test]
    fn admin_commissioning_is_timed() {
        let c = cluster(60).expect("AdministratorCommissioning");
        let ocw = c.find_command_ci("openCommissioningWindow").unwrap();
        assert!(ocw.is_timed);
    }

    #[test]
    fn descriptor_device_type_list_is_list_attr() {
        let c = cluster(29).expect("Descriptor");
        let a = c.attr(0).unwrap();
        assert_eq!(a.name, "deviceTypeList");
        assert!(a.is_list);
    }

    #[test]
    fn events_with_fields() {
        // BasicInformation StartUp event carries softwareVersion.
        let c = cluster(40).unwrap();
        let e = c.event(0).expect("StartUp");
        assert_eq!(e.name, "StartUp");
        assert!(e.fields.iter().any(|f| f.name == "softwareVersion"));
    }

    #[test]
    fn access_control_event_with_access_clause_and_all_events_survive() {
        // AccessControl's events are declared as
        // "fabric_sensitive info event access(read: administer) Name = N {"
        // -- qualifiers *and* an access(...) clause between "event" and the
        // name/code. A parser that only handles "critical event Name = N {"
        // fails to open this event's block, and its closing "}" then gets
        // misread as the cluster's closing brace, truncating the rest of
        // the cluster (the remaining 3 events, later attributes, structs,
        // and the ReviewFabricRestrictions command all silently vanish).
        let c = cluster(31).expect("AccessControl");
        assert_eq!(c.events.len(), 4, "all 4 AccessControl events must survive parsing");

        let e = c.event(0).expect("AccessControlEntryChanged");
        assert_eq!(e.name, "AccessControlEntryChanged");
        // adminNodeID=1, adminPasscodeID=2, changeType=3, latestValue=4, fabricIndex=254
        assert_eq!(e.fields.len(), 5);
        assert!(e.fields.iter().any(|f| f.name == "adminNodeID" && f.code == 1));
        assert!(e.fields.iter().any(|f| f.name == "adminPasscodeID" && f.code == 2));
        assert!(e.fields.iter().any(|f| f.name == "changeType" && f.code == 3));
        assert!(e.fields.iter().any(|f| f.name == "latestValue" && f.code == 4));
        // Also guards the separate "fabric_idx is a type, not a qualifier" fix:
        // this field would be dropped entirely if fabric_idx were stripped.
        assert!(e.fields.iter().any(|f| f.name == "fabricIndex" && f.code == 254 && f.ty == "fabric_idx"));

        // The cluster body continues past this event: its command must
        // still be present, proving the cluster wasn't closed early.
        assert!(c.find_command_ci("reviewFabricRestrictions").is_some());
    }
}
