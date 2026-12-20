# Based on: https://crane.dev/examples/quick-start-workspace.html

{
  inputs = {
    crane.url = "github:ipetkov/crane";
    nixpkgs.url = "github:NixOS/nixpkgs/release-26.05";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    treefmt-nix = {
      url = "github:numtide/treefmt-nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      crane,
      nixpkgs,
      rust-overlay,
      self,
      treefmt-nix,
      ...
    }:
    let
      supportedSystems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      forAllSystems = nixpkgs.lib.genAttrs supportedSystems;

      mkPkgs =
        system:
        import nixpkgs {
          inherit system;
          overlays = [ rust-overlay.overlays.default ];
        };

      mkNativeBuildInputs =
        pkgs: with pkgs; [
          pkg-config
          rustPlatform.bindgenHook
        ];

      treefmtEval = forAllSystems (
        system:
        let
          pkgs = mkPkgs system;
          rustNightly = pkgs.rust-bin.selectLatestNightlyWith (toolchain: toolchain.default);
        in
        treefmt-nix.lib.evalModule pkgs {
          projectRootFile = "flake.nix";
          programs.nixfmt.enable = true;
          programs.deadnix.enable = true;
          programs.rustfmt = {
            enable = true;
            package = rustNightly;
          };
          programs.taplo.enable = true;
        }
      );
    in
    {
      formatter = forAllSystems (system: treefmtEval.${system}.config.build.wrapper);

      devShells = forAllSystems (
        system:
        let
          pkgs = mkPkgs system;
        in
        {
          default = pkgs.mkShell {
            packages = with pkgs; [
              cargo-machete
              omnix
              rustup
              treefmtEval.${system}.config.build.wrapper
            ];
            nativeBuildInputs = mkNativeBuildInputs pkgs;
            # Keep `cargo fmt` on the same nightly rustfmt binary that `treefmt` uses.
            RUSTFMT = "${treefmtEval.${system}.config.programs.rustfmt.package}/bin/rustfmt";
          };
        }
      );

      checks = forAllSystems (
        system:
        let
          pkgs = mkPkgs system;
          rustToolchain = pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;
          craneLib = (crane.mkLib pkgs).overrideToolchain rustToolchain;

          commonArgs = {
            src = craneLib.cleanCargoSource ./.;
            pname = "oc";
            version = "0.0.0";
            strictDeps = true;

            nativeBuildInputs = mkNativeBuildInputs pkgs;

            # Fix that bindgen is rebuilt every time.
            NIX_OUTPATH_USED_AS_RANDOM_SEED = "aaaaaaaaaa";
          };

          # Build & cache deps across all checks.
          cargoArtifacts = craneLib.buildDepsOnly commonArgs;
        in
        {
          build = craneLib.cargoBuild (
            commonArgs
            // {
              inherit cargoArtifacts;
              cargoExtraArgs = "--all-features --all-targets";
            }
          );
          clippy = craneLib.cargoClippy (
            commonArgs
            // {
              inherit cargoArtifacts;
              cargoClippyExtraArgs = "--all-features --all-targets --tests -- --deny warnings";
            }
          );
          doc = craneLib.cargoDoc (
            commonArgs
            // {
              inherit cargoArtifacts;
              cargoDocExtraArgs = "--all-features --no-deps";
            }
          );
          test = craneLib.cargoTest (
            commonArgs
            // {
              inherit cargoArtifacts;
              cargoTestExtraArgs = "--all-features";
            }
          );
          treefmt = treefmtEval.${system}.config.build.check self;
        }
      );
    };
}
