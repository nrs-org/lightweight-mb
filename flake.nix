{
  description = "Compact Go MusicBrainz mirror";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  outputs = { self, nixpkgs }: let
    systems = [ "x86_64-linux" "aarch64-linux" ];
    forAllSystems = nixpkgs.lib.genAttrs systems;
  in {
    devShells = forAllSystems (system: let pkgs = import nixpkgs { inherit system; }; in {
      default = pkgs.mkShell {
        packages = [ pkgs.go pkgs.gcc pkgs.gnumake pkgs.sqlite pkgs.postgresql pkgs.zstd pkgs.pkg-config pkgs.curl pkgs.patch ];
      };
    });
  };
}
