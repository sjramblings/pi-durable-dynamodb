{
  description = "pi-durable-dynamodb dev shell: pinned bun and Node 22 for laptop and CI";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { self, nixpkgs }:
    let
      systems = [ "aarch64-darwin" "x86_64-linux" "aarch64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});

      # Bun pinned to an exact release so laptop and CI agree.
      bunVersion = "1.3.13";
      bunSources = {
        aarch64-darwin = { asset = "bun-darwin-aarch64"; hash = "sha256-VGfj9l26Umuf6pjwzOBO+vwMY+Fpcz7Ce4dqOtMtoZA="; };
        x86_64-linux   = { asset = "bun-linux-x64";      hash = "sha256-ecB3H6i5LDOq5B4VoODTB+qZ0OLwAxfHHGxTI3p44lo="; };
        aarch64-linux  = { asset = "bun-linux-aarch64";  hash = "sha256-cLrkGzkIsKEg4eWMXIrzDnSvrjuNEbDT/djnh937SyI="; };
      };

      pinnedBun = pkgs:
        let src = bunSources.${pkgs.stdenv.hostPlatform.system};
        in pkgs.bun.overrideAttrs (_: {
          version = bunVersion;
          src = pkgs.fetchurl {
            url = "https://github.com/oven-sh/bun/releases/download/bun-v${bunVersion}/${src.asset}.zip";
            inherit (src) hash;
          };
        });
    in
    {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = [
            (pinnedBun pkgs)
            pkgs.git
            pkgs.nodejs_22
          ];
          shellHook = ''
            export PATH="$PWD/node_modules/.bin:$PATH"
          '';
        };
      });
    };
}
