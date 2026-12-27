"""amber_mcp — Amber-compatible RNA mechanics via OpenMM + ParmEd.

Full AmberTools has no Windows conda build (conda-forge win-64 reports
PackagesNotFoundError), so the compute layer here is the portable stack that
is actually installed on the dev machine:

    PDBFixer   — clean/repair an RNA PDB (missing residues, hydrogens)
    OpenMM     — Amber14 force field, vacuum minimize/MD (no GBn templates
                 for RNA on Windows; explicit solvent needs Linux AmberTools)
    ParmEd     — read/write Amber prmtop|inpcrd and OpenMM SerializedSystem

Three tools, all long-job-aware in the same envelope as the rest of RNAHarness:

    amber_prepare    PDB -> cleaned structure + Amber topology/coords
    amber_minimize   PDB -> energy-minimized PDB + before/after energies
    amber_md         PDB -> short vacuum Langevin MD summary + final PDB

Every result is {ok, data, error, provenance, evidence}; branch on error.code.
Run:  python -m rnaharness.servers.amber_mcp
"""
from __future__ import annotations

import os
import tempfile
import time
from pathlib import Path
from typing import Any

from mcp.server.fastmcp import FastMCP

from .. import envelope as env

SOURCE = "amber"
FF_XML = "amber14-all.xml"
SOLVENT_XML = "tip3p.xml"

server = FastMCP(
    "amber_mcp",
    log_level="WARNING",
    instructions=(
        "Amber-compatible molecular mechanics for RNA structures, backed by "
        "OpenMM 8.x + ParmEd (AmberTools has no Windows conda build). "
        "amber_prepare cleans a PDB and writes Amber prmtop/inpcrd; "
        "amber_minimize runs energy minimization; amber_md runs short "
        "Langevin dynamics in vacuum. Energies are OpenMM potential "
        "energies in kJ/mol, NOT "
        "Amber kcal/mol — divide by 4.184 if you need Amber units. "
        "Every result is {ok,data,error,provenance,evidence}; branch on "
        "error.code, never on message text."
    ),
)


# --------------------------------------------------------------------------
# dependency probe (never import at module level — the cloud runtime lacks
# OpenMM and must still start and report dependency_missing cleanly)
# --------------------------------------------------------------------------
def _deps() -> tuple[Any, Any, Any] | None:
    try:
        import openmm
        import openmm.app as app
        import parmed
        try:
            from pdbfixer import PDBFixer
        except ImportError:
            PDBFixer = None  # type: ignore[assignment]
        return openmm, app, (parmed, PDBFixer)
    except ImportError:
        return None


def _require(need_fixer: bool = False) -> tuple[Any, ...] | dict:
    got = _deps()
    if got is None:
        return env.err(env.DEPENDENCY_MISSING, "openmm/parmed not installed",
                       env.provenance(SOURCE),
                       detail={"hint": "conda install -c conda-forge openmm pdbfixer parmed"})
    openmm, app, (parmed, fixer) = got
    if need_fixer and fixer is None:
        return env.err(env.DEPENDENCY_MISSING, "pdbfixer not installed",
                       env.provenance(SOURCE),
                       detail={"hint": "pip install pdbfixer"})
    return openmm, app, parmed, fixer


def _write_pdb(text: str, path: Path) -> None:
    path.write_text(text, encoding="ascii", errors="replace")


def _load_structure(app: Any, pdb: str, path: Path, fix: bool,
                    started: float) -> tuple[Any, Any, dict] | dict:
    """Return (topology, positions, fixer_or_None) or an error envelope."""
    _write_pdb(pdb, path)
    if not fix:
        return app.PDBFile(str(path)).topology, None, None  # positions read later
    try:
        from pdbfixer import PDBFixer
        fixer = PDBFixer(filename=str(path))
        fixer.removeHeterogens(keepWater=False)
        fixer.findMissingResidues()
        fixer.findMissingAtoms()
        fixer.addMissingAtoms()
        fixer.addMissingHydrogens(7.0)
        return fixer.topology, fixer.positions, fixer
    except Exception as exc:
        return env.err(env.BAD_REQUEST, f"PDBFixer failed: {exc}",
                       env.provenance(SOURCE, started_at=started))


def _system(app: Any, topology: Any, implicit: bool,
            started: float) -> tuple[Any, dict] | dict:
    """Build an Amber14 system in vacuum (NoCutoff).

    amber14-all.xml has no GBn templates for RNA, so implicit solvent cannot
    be built on this Windows stack; explicit solvent needs a Linux AmberTools
    build. Circular RNA (3'->5' bond) and non-standard termini make Amber
    templates reject residues — surface that as INVALID_PARAMS with the
    OpenMM diagnostic rather than a bare failure.
    """
    if implicit:
        return env.err(env.INVALID_PARAMS,
                       "implicit solvent (OBC2) is unavailable for RNA here",
                       env.provenance(SOURCE, started_at=started),
                       detail={"hint": (
                           "amber14-all.xml has no GBn templates for RNA; "
                           "pass implicit=false to run in vacuum (NoCutoff). "
                           "Explicit-solvent MD needs a Linux AmberTools/"
                           "OpenMM build with tip3p + PME.")})
    ff = app.ForceField(FF_XML)
    try:
        system = ff.createSystem(topology, nonbondedMethod=app.NoCutoff,
                                 constraints=app.HBonds)
    except Exception as exc:
        return env.err(env.INVALID_PARAMS,
                       f"Amber14 force field rejected the structure: {exc}",
                       env.provenance(SOURCE, started_at=started),
                       detail={"hint": (
                           "Linear RNA with standard A/C/G/U termini works; "
                           "circular RNA (3'->5' bond) and non-standard "
                           "residues need custom force-field patches.")})
    prov = {"forcefield": FF_XML, "solvent": "vacuum (NoCutoff)"}
    return system, prov


def _energy(system: Any, positions: Any, topology: Any, platform: Any) -> float:
    import openmm
    integrator = _integrator()
    ctx = (openmm.Context(system, integrator, platform) if platform is not None
           else openmm.Context(system, integrator))
    try:
        ctx.setPositions(positions)
        state = ctx.getState(getEnergy=True)
        return float(state.getPotentialEnergy().value_in_unit(
            openmm.unit.kilojoule_per_mole))
    finally:
        del ctx


def _integrator(dt: float = 0.002, temperature: float = 300.0):
    import openmm
    return openmm.LangevinIntegrator(
        temperature * openmm.unit.kelvin,
        1.0 / openmm.unit.picosecond,
        dt * openmm.unit.picosecond,
    )


def _platform(name: str = ""):
    import openmm
    if name:
        for i in range(openmm.Platform.getNumPlatforms()):
            p = openmm.Platform.getPlatform(i)
            if p.getName().lower() == name.lower():
                return p
        raise ValueError(f"platform {name!r} not available")
    return None  # OpenMM picks the fastest available


# --------------------------------------------------------------------------
# tools
# --------------------------------------------------------------------------
@server.tool(description=(
    "Prepare an RNA PDB for Amber-compatible MD: repair missing atoms/"
    "hydrogens with PDBFixer, apply the Amber14 force field, and write "
    "Amber prmtop/inpcrd files. use_when: you have a raw RNA PDB and need "
    "Amber-format topology/coordinates. not_for: 3D structure prediction "
    "(use rhofold) or docking (use rdock/haddock3). "
    "Returns file paths and atom counts; artifacts stay on the dev machine."
))
def amber_prepare(pdb: str, fix: bool = True, implicit: bool = False,
                  out_dir: str = "") -> dict:
    started = time.monotonic()
    req = _require(need_fixer=fix)
    if isinstance(req, dict):
        return req
    openmm, app, parmed, _fixer = req
    try:
        with tempfile.TemporaryDirectory(prefix="amber-prep-") as tmp:
            path = Path(out_dir or tmp) / "input.pdb"
            if out_dir:
                Path(out_dir).mkdir(parents=True, exist_ok=True)
            top = _load_structure(app, pdb, path, fix, started)
            if isinstance(top, dict):
                return top
            topology, positions, _ = top
            if positions is None:
                positions = app.PDBFile(str(path)).getPositions()
            built = _system(app, topology, implicit, started)
            if isinstance(built, dict):
                return built
            system, meta = built
            base = Path(out_dir or tmp) / "amber"
            # Native, reliable artifacts: cleaned PDB + serialized OpenMM
            # system. Amber prmtop/inpcrd are best-effort: ParmEd cannot
            # always reconstruct Amber bond types from a NoCutoff system.
            with open(str(base) + "_prepared.pdb", "w", encoding="ascii") as fh:
                app.PDBFile.writeFile(topology, positions, fh)
            with open(str(base) + "_system.xml", "w", encoding="utf-8") as fh:
                fh.write(openmm.XmlSerializer.serialize(system))
            files = {"pdb": str(base) + "_prepared.pdb",
                     "system_xml": str(base) + "_system.xml"}
            try:
                structure = parmed.openmm.load_topology(
                    topology, system=system, xyz=positions)
                structure.save(str(base) + ".prmtop", overwrite=True)
                structure.save(str(base) + ".inpcrd", overwrite=True)
                files["prmtop"] = str(base) + ".prmtop"
                files["inpcrd"] = str(base) + ".inpcrd"
            except Exception as exc:
                files["amber_files_error"] = (
                    f"prmtop export unavailable from OpenMM system: {exc}")
            return env.ok({
                **files,
                "n_atoms": len(positions),
                "n_residues": sum(1 for _ in topology.residues()),
                **meta,
            }, env.provenance(SOURCE, version=f"openmm-{openmm.__version__}",
                              started_at=started))
    except Exception as exc:
        return env.err(env.UNKNOWN, f"amber_prepare failed: {exc}",
                       env.provenance(SOURCE, started_at=started))


@server.tool(description=(
    "Energy-minimize an RNA PDB with the Amber14 force field (OpenMM L-BFGS). "
    "use_when: you need to relax a modeled RNA structure before scoring or "
    "dynamics. not_for: importing a structure — use amber_prepare. "
    "max_steps caps the run (default 1000). Returns initial/final potential "
    "energies in kJ/mol and the minimized PDB text."
))
def amber_minimize(pdb: str, max_steps: int = 1000, implicit: bool = False,
                   fix: bool = True, platform: str = "") -> dict:
    started = time.monotonic()
    req = _require(need_fixer=fix)
    if isinstance(req, dict):
        return req
    openmm, app, _parmed, _fixer = req
    try:
        with tempfile.TemporaryDirectory(prefix="amber-min-") as tmp:
            path = Path(tmp) / "input.pdb"
            top = _load_structure(app, pdb, path, fix, started)
            if isinstance(top, dict):
                return top
            topology, positions, _ = top
            if positions is None:
                positions = app.PDBFile(str(path)).getPositions()
            built = _system(app, topology, implicit, started)
            if isinstance(built, dict):
                return built
            system, meta = built
            plat = _platform(platform)
            e0 = _energy(system, positions, topology, plat)
            integrator = openmm.VerletIntegrator(0.001 * openmm.unit.picosecond)
            ctx = (openmm.Context(system, integrator, plat) if plat is not None
                   else openmm.Context(system, integrator))
            try:
                ctx.setPositions(positions)
                openmm.LocalEnergyMinimizer.minimize(
                    ctx, maxIterations=max(0, min(int(max_steps), 100000)))
                state = ctx.getState(getPositions=True, getEnergy=True)
                e1 = float(state.getPotentialEnergy().value_in_unit(
                    openmm.unit.kilojoule_per_mole))
                positions = state.getPositions()
            finally:
                del ctx, integrator
            out = Path(tmp) / "minimized.pdb"
            with open(out, "w", encoding="ascii") as fh:
                app.PDBFile.writeFile(topology, positions, fh)
            return env.ok({
                "energy_initial_kj_mol": e0,
                "energy_final_kj_mol": e1,
                "energy_drop_kj_mol": e0 - e1,
                "pdb": out.read_text(encoding="ascii")[:200000],
                **meta,
            }, env.provenance(SOURCE, version=f"openmm-{openmm.__version__}",
                              started_at=started))
    except Exception as exc:
        return env.err(env.UNKNOWN, f"amber_minimize failed: {exc}",
                       env.provenance(SOURCE, started_at=started))


@server.tool(description=(
    "Short vacuum Langevin dynamics of an RNA PDB with the Amber14 force "
    "field. Runs in vacuum (NoCutoff) — implicit/explicit solvent is not "
    "available on this Windows stack. use_when: you need quick conformational "
    "sampling or a thermalized ensemble. not_for: high-accuracy free energy "
    "(too short), solution-phase energies, or structure prediction "
    "(use rhofold). steps is capped at 100000 (~200 ps at 2 fs). "
    "Returns mean/std potential energy in kJ/mol and the final PDB."
))
def amber_md(pdb: str, steps: int = 10000, temperature: float = 300.0,
             implicit: bool = False, fix: bool = True, platform: str = "") -> dict:
    started = time.monotonic()
    steps = max(1, min(int(steps), 100000))
    req = _require(need_fixer=fix)
    if isinstance(req, dict):
        return req
    openmm, app, _parmed, _fixer = req
    try:
        with tempfile.TemporaryDirectory(prefix="amber-md-") as tmp:
            path = Path(tmp) / "input.pdb"
            top = _load_structure(app, pdb, path, fix, started)
            if isinstance(top, dict):
                return top
            topology, positions, _ = top
            if positions is None:
                positions = app.PDBFile(str(path)).getPositions()
            built = _system(app, topology, implicit, started)
            if isinstance(built, dict):
                return built
            system, meta = built
            integrator = _integrator(temperature=temperature)
            plat = _platform(platform)
            ctx = (openmm.Context(system, integrator, plat) if plat is not None
                   else openmm.Context(system, integrator))
            energies: list[float] = []
            try:
                ctx.setPositions(positions)
                openmm.LocalEnergyMinimizer.minimize(ctx, maxIterations=200)
                for _ in range(steps // 100 + 1):
                    integrator.step(100)
                    s = ctx.getState(getEnergy=True)
                    energies.append(float(s.getPotentialEnergy().value_in_unit(
                        openmm.unit.kilojoule_per_mole)))
                final = ctx.getState(getPositions=True)
                positions = final.getPositions()
            finally:
                del ctx, integrator
            mean = sum(energies) / len(energies)
            var = sum((e - mean) ** 2 for e in energies) / len(energies)
            out = Path(tmp) / "final.pdb"
            with open(out, "w", encoding="ascii") as fh:
                app.PDBFile.writeFile(topology, positions, fh)
            return env.ok({
                "steps": steps,
                "temperature_k": temperature,
                "energy_mean_kj_mol": mean,
                "energy_std_kj_mol": var ** 0.5,
                "energy_first_kj_mol": energies[0],
                "energy_last_kj_mol": energies[-1],
                "pdb": out.read_text(encoding="ascii")[:200000],
                **meta,
            }, env.provenance(SOURCE, version=f"openmm-{openmm.__version__}",
                              started_at=started))
    except Exception as exc:
        return env.err(env.UNKNOWN, f"amber_md failed: {exc}",
                       env.provenance(SOURCE, started_at=started))


def main() -> None:
    server.run()


if __name__ == "__main__":
    main()
