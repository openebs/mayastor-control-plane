# It would be cool to produce OCI images instead of docker images to
# avoid dependency on docker tool chain. Though the maturity of OCI
# builder in nixpkgs is questionable which is why we postpone this step.

{ pkgs, xfsprogs_5_16, rdma-core, busybox, dockerTools, lib, e2fsprogs_1_46_5, btrfs-progs, utillinux, fetchurl, fetchpatch, control-plane, tini, sourcer, img_tag ? "", img_org ? "", img_prefix }:
let
  repo-org = if img_org != "" then img_org else "${builtins.readFile (pkgs.runCommand "repo_org" {
    buildInputs = with pkgs; [ git ];
   } ''
    export GIT_DIR="${sourcer.git-src}/.git"
    cp ${sourcer.repo-org}/git-org-name.sh .
    patchShebangs ./git-org-name.sh
    ./git-org-name.sh ${sourcer.git-src} --case lower --remote origin > $out
  '')}";
  xfsprogs = xfsprogs_5_16;
  e2fsprogs_1_46_2 = (e2fsprogs_1_46_5.overrideAttrs (oldAttrs: rec {
    version = "1.46.2";
    src = fetchurl {
      url = "mirror://sourceforge/${oldAttrs.pname}/${oldAttrs.pname}-${version}.tar.gz";
      sha256 = "1mawh41ikrxy2nwhxdrza0dcxhs061mfrq8jraghbp2vyss2d7zp";
    };
    patches = [
      (fetchpatch {
        name = "CVE-2022-1304.patch";
        url = "https://git.kernel.org/pub/scm/fs/ext2/e2fsprogs.git/patch/?id=ab51d587bb9b229b1fade1afd02e1574c1ba5c76";
        sha256 = "sha256-YEEow34/81NBOc6F6FS6i505FCQ7GHeIz0a0qWNs7Fg=";
      })
      (fetchpatch {
        # avoid using missing __GNUC_PREREQ(X,Y)
        url = "https://raw.githubusercontent.com/void-linux/void-packages/9583597eb3e6e6b33f61dbc615d511ce030bc443/srcpkgs/e2fsprogs/patches/fix-glibcism.patch";
        sha256 = "1gfcsr0i3q8q2f0lqza8na0iy4l4p3cbii51ds6zmj0y4hz2dwhb";
        excludes = [ "lib/ext2fs/hashmap.h" ];
        extraPrefix = "";
      })
    ];
    doCheck = false;
  }));
  tag = if img_tag != "" then img_tag else control-plane.version;
  image_suffix = { "release" = ""; "debug" = "-dev"; "coverage" = "-cov"; };
  license_src = sourcer.whitelistSource ../../.. [ "LICENSE" ];
  vendor = "OpenEBS";
  maintainer = "OpenEBS Authors (https://github.com/openebs/community)";
  # `release` identifies a build of a given `version`. Nothing here
  # distinguishes one rebuild of a version from another, so it is fixed rather
  # than threaded through from a build argument nothing would ever set.
  release = "1";
  # Images run as an unprivileged uid unless an image opts out with
  # `user = null`, which leaves User unset and so runs as root.
  nonroot-user = "65534:65534";
  build-control-plane-image = { buildType, name, package, description, summary ? description, config ? { }, user ? nonroot-user }:
    dockerTools.buildImage {
      inherit tag;
      created = "now";
      extraCommands = ''
        mkdir -p licenses
        cp --no-preserve=mode ${license_src}/LICENSE licenses/LICENSE
      '';
      name = "${repo-org}/${img_prefix}-${name}${image_suffix.${buildType}}";
      copyToRoot = [ tini busybox package pkgs.cacert ];
      config = {
        Entrypoint = [ "tini" "--" package.binary ];
        Labels = {
          inherit vendor maintainer summary description release;
          name = "${img_prefix}-${name}${image_suffix.${buildType}}";
          version = tag;
        };
      } // lib.optionalAttrs (user != null) {
        User = user;
      } // config;
    };
  descriptions = {
    core = "Mayastor core agent - the control plane's central agent, reconciling nodes, pools, volumes and nexuses.";
    jsongrpc = "Mayastor JSON-gRPC agent - relays JSON-RPC calls to the data plane on behalf of the control plane.";
    dr = "Mayastor DR agent - replicates volumes to a peer cluster through an object store.";
    dr-mover = "Mayastor DR mover - moves a volume's data between the io-engine beside it and a DR object store.";
    ha = {
      node = "Mayastor HA node agent - watches local NVMe-oF paths and reports broken ones to the cluster agent.";
      cluster = "Mayastor HA cluster agent - drives switchover of volume targets when a node reports a failed path.";
    };
    diskpool = "Mayastor DiskPool operator - reconciles DiskPool custom resources against control plane pools.";
    controller = "Mayastor CSI controller - provisions, attaches and snapshots Mayastor volumes.";
    node = "Mayastor CSI node plugin - stages, mounts and unmounts Mayastor volumes on the node.";
    api-rest = "Mayastor REST API server - serves the control plane's OpenAPI over HTTP and HTTPS.";
  };
  build-agent-image = { buildType, name, user ? nonroot-user }:
    build-control-plane-image {
      inherit buildType user;
      name = "agent-${name}";
      package = control-plane.${buildType}.agents.${name};
      description = descriptions.${name};
    };
  build-agent-cat-image = { buildType, name, category, user ? nonroot-user }:
    build-control-plane-image {
      inherit buildType user;
      name = "agent-${category}-${name}";
      package = control-plane.${buildType}.agents.${category}.${name};
      description = descriptions.${category}.${name};
    };
  build-rest-image = { buildType }:
    build-control-plane-image {
      inherit buildType;
      name = "api-rest";
      package = control-plane.${buildType}.api-rest;
      description = descriptions.api-rest;
      config = {
        ExposedPorts = {
          "8080/tcp" = { };
          "8081/tcp" = { };
        };
      };
    };
  build-operator-image = { buildType, name }:
    build-control-plane-image {
      inherit buildType;
      name = "operator-${name}";
      package = control-plane.${buildType}.operators.${name};
      description = descriptions.${name};
    };
  build-csi-image = { buildType, name, config ? { }, user ? nonroot-user }:
    build-control-plane-image {
      inherit buildType config user;
      name = "csi-${name}";
      package = control-plane.${buildType}.csi.${name};
      description = descriptions.${name};
    };
in
let
  build-agent-images = { buildType }: {
    core = build-agent-image {
      inherit buildType;
      name = "core";
    };
    jsongrpc = build-agent-image {
      inherit buildType;
      name = "jsongrpc";
    };
    dr = build-agent-image {
      inherit buildType;
      name = "dr";
    };
    dr-mover = build-agent-image {
      inherit buildType;
      name = "dr-mover";
      # Connects to the unix socket the io-engine beside it creates, and the io-engine
      # runs as root, so root is not incidental here.
      user = null;
    };
    ha = rec {
      build-ha-agent-image = { buildType, name, user ? nonroot-user }:
        build-agent-cat-image {
          inherit buildType name user;
          category = "ha";
        };
      node = build-ha-agent-image {
        inherit buildType;
        name = "node";
        # Runs privileged with hostPath mounts into /dev, /sys and /run/udev,
        # so root is not incidental here.
        user = null;
      };
      cluster = build-ha-agent-image {
        inherit buildType;
        name = "cluster";
      };
    };
  };
  build-operator-images = { buildType }: {
    diskpool = build-operator-image { inherit buildType; name = "diskpool"; };
  };
  build-csi-images = { buildType }: {
    controller = build-csi-image { inherit buildType; name = "controller"; };
    node = build-csi-image {
      inherit buildType;
      name = "node";
      # Mounts filesystems and uses mknod, privileged with hostPath mounts into
      # /dev, /sys and the kubelet plugin tree, so root is not incidental here.
      user = null;
      config = {
        Env = [ "PATH=${lib.makeBinPath [ "/" xfsprogs rdma-core e2fsprogs_1_46_2 btrfs-progs utillinux ]}" ];
      };
    };
  };
in

let
  build-images = { buildType }: {
    agents = build-agent-images { inherit buildType; } // {
      recurseForDerivations = true;
    };
    operators = build-operator-images { inherit buildType; } // {
      recurseForDerivations = true;
    };
    csi = build-csi-images { inherit buildType; } // {
      recurseForDerivations = true;
    };
    rest = build-rest-image { inherit buildType; };
  };
in
{
  release = build-images { buildType = "release"; };
  debug = build-images { buildType = "debug"; };
}
