"""Cut the Tier-2 axis table out of a LOINC release.

Build-time only: reads the licensed ``Loinc.csv`` from an unpacked LOINC
release directory and writes the rows the resolver is allowed to answer with.
Rows are deleted, never edited (LOINC licence 5.8 section 3); every column that
leaves here is a LOINC column with its content unchanged.

The question for every code is whether it can carry one result about a
person: their body, a specimen of theirs, or the fetus they carry. The rule,
measured on LOINC 2.83 (65,841 of 99,737 ACTIVE codes):

    STATUS == ACTIVE
    and CLASSTYPE in {1 laboratory, 2 clinical}
    and CLASS family not in DROP_FAMILIES
    and (CLASS family in READING_FAMILIES implies `reading_gate`)
    and SCALE_TYP not in {Doc, Nar, -, Set, Multi}
    and (CLASS in H&P classes implies SCALE_TYP in {Qn, Ord})
    and (CLASS is PANEL.* implies subclass in PANEL_KEEP)
    and not about something other than the person (`not_the_person`)
    or the code is on the explicit whitelist (device base table + metrics)
    minus rows carrying EXTERNAL_COPYRIGHT_NOTICE (owner's call, 2026-09-14)

and a set of codes that differ only in the side of the body (`side_sets`) is
kept whole or not at all, which `broken_side_sets` checks at build time.

The 2026-09-20 rule dropped nine families whole as families that "never hold
a reading" (63,416 codes). Each of them holds readings beside its documents and
orders, and the resolver benchmark it was measured on has no case from any
of them, so the loss did not show (#449): every left- and right-eye code
(axial length 64742-0/66067-0, intraocular pressure 79892-6/79893-4), CD4
count 24467-3 and the CD4/CD8 ratio, fetal biometry, DXA T-scores and liver
stiffness. A name for one of them answered nothing or a wrong code: `CD4+ T
cells` answered a SARS-CoV-2 stimulation assay (101644-3). Taken back whole,
the same families brought codes that are no reading of the person and whose
related names carry everyday words: a fetal weight computed from four
measurements answered `头围`, a CD4 cytokine-stimulation ratio `TNF-α`.
`reading_gate` drops them, and `answer_snapshot.tsv` shows every name whose
answer a new cut changes.

Usage:
    python -m standardize_build.loinc_cut --loinc /path/to/Loinc_2.83 --out mirobody/standardize/data/loinc
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable
from pathlib import Path

# CLASS families whose codes are not results about a person: documents and
# attachments, orders, survey and research instruments, registry, trial and
# tumour-registry fields, administered doses and intake, facility statistics.
# "PATIENT SAFETY" and "NR STATS" are single families with a space in them, so
# this is a literal tuple, not split().
DROP_FAMILIES = frozenset((
    "SURVEY", "DOC", "ATTACH", "ADMIN", "PHENX", "NIH", "DENTAL", "DOCUMENT", "NEMSIS",
    "CLINTRIAL", "PATIENT SAFETY", "TIMP", "ART", "MEPS", "APTA", "UPDRS", "HL7", "LABORDERS", "NR STATS",
    "TUMRRGT", "SURG", "ED", "TRAUMA", "IO_OUT", "IO_IN", "IO", "IO_IN_SALTS+CALS", "VACCIN", "MEDS",
    "PUBLICHEALTH", "TRNSPLNT", "ONCOLOGY", "ICU", "FUNCTION", "VOLUME", "MISC", "DRUGDOSE",
))

#: Families that hold readings among their documents, orders and device
#: records, gated code by code (`reading_gate`): eye and ear exams, obstetric
#: ultrasound, lymphocyte subsets, imaging measurements (bone density, liver
#: stiffness), neonatal scores, vascular and gastric measurements, specimen
#: volume and appearance.
READING_FAMILIES = frozenset(("EYE", "OB", "AUDIO", "CELLMARK", "RAD", "NEONAT", "GEN", "GI", "SPEC"))
READING_SCALES = frozenset({"Qn", "Ord", "OrdQn"})
#: Properties that say when or who, never what was measured.
NOT_A_MEASURE = frozenset({"TmStp", "TmStpRange", "Date", "DateRange", "Addr", "ID", "EmailAddr", "Tele", "URI"})
#: Reading-family classes about a device, a prescription, a treatment or a
#: questionnaire: contact-lens fitting, spectacles and the lensmeter that reads
#: them, retinal laser parameters, eye-history questions.
NOT_A_READING_CLASS = frozenset({"EYE.CONTACT_LENS", "EYE.GLASSES", "EYE.LENSOMETRY", "EYE.RETINAL_RX", "EYE.HX",
                                 "EYE.HX.NEI"})
#: A specimen's own bookkeeping, its quality flags and the laboratory's own
#: steps: the sample's age, transport and refusal, a hemolysed or clotted
#: tube, a urine's temperature at collection (a drug test's tamper check), an
#: internal control, a culture's growth, flow cytometry's event count. Kept
#: with their families, they answered `标本年龄`, `细胞生长` and `内部对照结果`.
SPEC_BOOKKEEPING = re.compile(
    r"interference index|^Specimen collection|^Number of specimens|^Specimen age|^Specimen sent|"
    r"^Internal control|^Refused specimen|pH acceptable|^Weight container|^Collection interval|"
    r"^Sample (hemolyzed|icteric|lipemic)|^Cell growth|^Events counted|^Cell suspension|^Packed erythrocytes$",
    re.I,
)
#: A fetal size or age computed from other measurements or read off a
#: reference curve (`Body weight` by `US+Estimated from AC&BPD&FL&HC`,
#: `Occipital frontal diameter` by `US.estimated from ASUM 2000`). Its
#: related names carry every measurement it is computed from, so kept,
#: `头围`, `Head circumference`, `二顶径` and `股骨长度` each answered a
#: fetal weight formula. An age dated from the mother's own
#: dates (last period, ovulation, the chosen delivery date) is kept.
DERIVED_ESTIMATE = re.compile(
    r"stimated from (?!last menstrual period|ovulation date|selected delivery date|conception|LMP\b|EDD\b)", re.I)
#: An incubator's or a refraction instrument's settings: the device, not the
#: person in or behind it.
DEVICE_SETTING = re.compile(r"\bmode\b|^Lens used|Viewing distance|vertex distance", re.I)
INSTRUMENT_SYSTEMS = ("Infant microenvironment",)
#: Water, feed, the air in transit: what a test measured around the person.
ENVIRONMENT_SYSTEMS = frozenset({"Water", "Feed", "Envir", "Air", "Food"})
#: A cell population's response to a stimulus in the laboratory (`CD4 TNF
#: alpha-expressing`, `CMV antigen stimulated CD107a+b expressing`): a
#: research assay whose related names list the cytokine, and `TNF-α` then
#: answered it rather than the serum cytokine (3074-2).
FUNCTIONAL_ASSAY = re.compile(r"expressing|stimulated", re.I)
#: An exam's own metrics: fluoroscopy time and radiation dose.
RAD_PROCEDURE = re.compile(r"^Fluoroscopy|dose\b", re.I)
#: A blood product unit is not the person it is transfused into, and an
#: inventory attribute is not a reading of the device it describes.
PRODUCT_UNIT = re.compile(r"(^|\^)BPU\b")
DEVICE_ATTRIBUTE = re.compile(r"^(Type|Name|Vendor name|Model|Lot number|Serial number|Manufacturer|Device name|"
                              r"Cleaning method|Institution inventory number)\b", re.I)

DROP_SCALES = frozenset({"Doc", "Nar", "-", "Set", "Multi"})

HP_CLASSES = frozenset({"H&P.HX", "H&P.PX", "H&P.HX.LAB", "H&P.SURG PROC"})
HP_KEEP_SCALES = frozenset({"Qn", "Ord"})

#: Panel subclasses whose members are readings we keep. The laboratory ones
#: came first; the second line is the vital-sign and personal-record family,
#: without which "blood pressure" has no panel code to land on and falls to a
#: sibling (measured: it answered 8462-4 Diastolic, and 9855-8 "special
#: circumstances" for 血压). PANEL.PHR is literally the personal health record:
#: diabetes, pedometer, weight and height tracking. PANEL.DEVICES is left out —
#: it describes the instrument ("Glucose meter device panel"), not a reading.
PANEL_KEEP = frozenset(
    "CHEM HEM/BC UA COAG SERO MICRO ALLERGY DRUG/TOX MOLPATH BLDBK CLIN H&P NUTRITION&DIET ABXBACT CHAL HLA"
    " VITALS BP BDYTMP PHR PULM".split()
)

AXIS_COLUMNS = (
    "LOINC_NUM COMPONENT PROPERTY TIME_ASPCT SYSTEM SCALE_TYP METHOD_TYP CLASS CLASSTYPE STATUS "
    "LONG_COMMON_NAME SHORTNAME DisplayName CONSUMER_NAME EXAMPLE_UCUM_UNITS COMMON_TEST_RANK "
    "PanelType VersionFirstReleased VersionLastChanged"
).split()

GATED_COLUMNS = "LOINC_NUM CLASS CLASSTYPE SCALE_TYP LONG_COMMON_NAME gate".split()


def family(loinc_class: str) -> str:
    return loinc_class.split(".", 1)[0]


def panel_subclass(loinc_class: str) -> str:
    parts = loinc_class.split(".")
    return parts[1] if len(parts) > 1 else ""


def gate(row: dict[str, str]) -> str:
    """Why a row is out, or "" when it stays. Checked in the order the rule lists."""
    if row["STATUS"] != "ACTIVE":
        return "status"
    if row["CLASSTYPE"] not in ("1", "2"):
        return "classtype"
    cls = row["CLASS"]
    if family(cls) in DROP_FAMILIES:
        return "class"
    if family(cls) in READING_FAMILIES:
        why = reading_gate(row)
        if why:
            return why
    if family(cls) == "PANEL":
        # Panels are organizers, not readings: their SCALE is "-" by design
        # and the scale gate does not apply to them. A kept subclass can
        # still test a product unit: 90425-0, culture of a platelet unit,
        # answered `BPU ID` once the unit's own codes were cut.
        return not_the_person(row) if panel_subclass(cls) in PANEL_KEEP else "panel"
    scale = row["SCALE_TYP"]
    if scale in DROP_SCALES:
        return "scale"
    if cls in HP_CLASSES and scale not in HP_KEEP_SCALES:
        return "hp-scale"
    return not_the_person(row)


def reading_gate(row: dict[str, str]) -> str:
    """Why a code of a reading family is out, or "": it must take a value
    (Qn, Ord or OrdQn; a family's Nom codes are mostly device and image
    metadata), observe rather than order, measure rather than date, and be
    about the person rather than their spectacles, a specimen's paperwork,
    an instrument's settings, the environment, a value computed from other
    measurements or a laboratory stimulation, or the exam's own dose."""
    cls = row["CLASS"]
    if row["SCALE_TYP"] not in READING_SCALES:
        return "reading:scale"
    if row["ORDER_OBS"] == "Order":
        return "reading:order"
    if row["PROPERTY"] in NOT_A_MEASURE:
        return "reading:when-or-who"
    if cls in NOT_A_READING_CLASS:
        return "reading:not-the-person"
    if SPEC_BOOKKEEPING.search(row["COMPONENT"]) or (row["COMPONENT"] == "Clot" and row["SYSTEM"] == "XXX") \
            or (family(cls) == "SPEC" and row["PROPERTY"] == "Temp" and row["SYSTEM"] == "Urine"):
        return "reading:specimen-bookkeeping"
    if family(cls) == "OB" and DERIVED_ESTIMATE.search(row["METHOD_TYP"]):
        return "reading:derived-estimate"
    if row["SYSTEM"].startswith(INSTRUMENT_SYSTEMS) or (family(cls) == "EYE" and DEVICE_SETTING.search(row["COMPONENT"])):
        return "reading:device-setting"
    if row["SYSTEM"] in ENVIRONMENT_SYSTEMS:
        return "reading:environment"
    if family(cls) == "CELLMARK" and FUNCTIONAL_ASSAY.search(row["COMPONENT"]):
        return "reading:functional-assay"
    if family(cls) == "RAD" and RAD_PROCEDURE.search(row["COMPONENT"]):
        return "reading:procedure-metric"
    return ""


def not_the_person(row: dict[str, str]) -> str:
    """Why a code the families keep is about something other than a person,
    or "": a test on a donated blood product unit, a volume of product
    transfused (an intake record, which the IO families drop), a device's
    inventory attribute. None of them is a benchmark case or a whitelisted
    code, measured on LOINC 2.83."""
    system = row["SYSTEM"]
    if PRODUCT_UNIT.search(system):
        return "foreign:product-unit"
    if system == "Dose" and row["CLASS"] == "BLDBK":
        return "foreign:transfused"
    if (system.endswith("device") or system == "{Device}") and row["SCALE_TYP"] == "Nom" \
            and DEVICE_ATTRIBUTE.search(row["COMPONENT"]):
        return "foreign:device-attribute"
    return ""


def decide(row: dict[str, str], whitelist: dict[str, str]) -> tuple[str, bool]:
    """`(why, whitelisted)`: why the row is out ("" when it stays), and
    whether the whitelist is what kept it. The licence notice wins over the
    whitelist."""
    why = gate(row)
    whitelisted = bool(why) and row["LOINC_NUM"] in whitelist
    if whitelisted:
        why = ""
    if not why and row["EXTERNAL_COPYRIGHT_NOTICE"].strip():
        why = "licence"
    return why, whitelisted and not why


_SIDE = re.compile(r"^(?P<base>.*?)\.(?P<side>left|right|bilateral)(?P<rest>(\..*)?(\^.*)?)$", re.I)


def side_sets(rows: Iterable[dict[str, str]]) -> list[list[str]]:
    """The ACTIVE codes that measure one thing on each side of the body, one
    list per thing: every axis equal but the SYSTEM, which differs only in
    `.left`, `.right` or `.bilateral` (`Eye.right`, `Kidney.left^Fetus`) or
    in having none. Only sets with a left or a right member."""
    sets: dict[tuple[str, ...], list[tuple[str, str]]] = defaultdict(list)
    for r in rows:
        if r["STATUS"] != "ACTIVE":
            continue
        m = _SIDE.match(r["SYSTEM"])
        base, side = (m["base"] + (m["rest"] or ""), m["side"].lower()) if m else (r["SYSTEM"], "")
        key = (r["COMPONENT"], r["PROPERTY"], r["TIME_ASPCT"], base, r["SCALE_TYP"], r["METHOD_TYP"])
        sets[key].append((side, r["LOINC_NUM"]))
    return [sorted(code for _, code in members) for members in sets.values()
            if any(side in ("left", "right") for side, _ in members)]


def broken_side_sets(rows: Iterable[dict[str, str]], kept: set[str], licensed_out: set[str]) -> list[list[str]]:
    """The side sets the cut keeps in part. A bundle with one eye's code
    would file the other eye's reading under it, the way every unsided name
    once did (#449). A member out only for its licence notice does not break
    its set: the notice is not ours to reproduce."""
    return [members for members in side_sets(rows)
            if any(c in kept for c in members) and not all(c in kept or c in licensed_out for c in members)]


def read_whitelist(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    with path.open(encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            code, _, reason = line.partition("\t")
            out[code] = reason
    return out


def cut_rows(rows: list[dict[str, str]], whitelist: dict[str, str]) -> tuple[list[dict[str, str]], list[tuple[dict[str, str], str]], Counter]:
    """`(kept, out, reasons)` for a release's rows: the rows kept, each ACTIVE
    row left out with why, and a count by reason (`whitelist` counts what the
    whitelist kept). Raises when a side set is kept in part."""
    kept: list[dict[str, str]] = []
    out: list[tuple[dict[str, str], str]] = []
    reasons: Counter = Counter()
    for row in rows:
        why, whitelisted = decide(row, whitelist)
        reasons["whitelist"] += whitelisted
        if why:
            reasons[why] += 1
            if row["STATUS"] == "ACTIVE":
                out.append((row, why))
            continue
        kept.append(row)
    broken = broken_side_sets(rows, {r["LOINC_NUM"] for r in kept},
                              {r["LOINC_NUM"] for r, why in out if why == "licence"})
    if broken:
        raise SystemExit(f"the cut keeps {len(broken)} side sets in part, e.g. {broken[:3]}")
    return kept, out, reasons


def read_rows(loinc_csv: Path) -> list[dict[str, str]]:
    with loinc_csv.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        missing = [c for c in (*AXIS_COLUMNS, "ORDER_OBS", "EXTERNAL_COPYRIGHT_NOTICE") if c not in reader.fieldnames]
        if missing:
            raise SystemExit(f"{loinc_csv}: missing columns {missing}")
        return list(reader)


def cut(loinc_csv: Path, whitelist: dict[str, str]) -> tuple[list[dict[str, str]], list[dict[str, str]], Counter]:
    kept, out, reasons = cut_rows(read_rows(loinc_csv), whitelist)
    gated = [{**{c: row[c] for c in GATED_COLUMNS if c != "gate"}, "gate": why} for row, why in out]
    return [{c: row[c] for c in AXIS_COLUMNS} for row in kept], gated, reasons


def write_tsv(path: Path, rows: list[dict[str, str]], columns: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, delimiter="\t", lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
        w.writeheader()
        w.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--loinc", required=True, type=Path, help="unpacked LOINC release directory")
    ap.add_argument("--out", required=True, type=Path, help="output directory (axis.tsv, gated.tsv)")
    ap.add_argument("--whitelist", type=Path, default=Path(__file__).with_name("whitelist.tsv"))
    args = ap.parse_args(argv)

    loinc_csv = args.loinc / "LoincTable" / "Loinc.csv"
    if not loinc_csv.exists():
        raise SystemExit(f"missing release file: {loinc_csv}")
    whitelist = read_whitelist(args.whitelist)
    kept, gated, reasons = cut(loinc_csv, whitelist)

    kept.sort(key=lambda r: r["LOINC_NUM"])
    gated.sort(key=lambda r: r["LOINC_NUM"])
    write_tsv(args.out / "axis.tsv", kept, AXIS_COLUMNS)
    write_tsv(args.out / "gated.tsv", gated, GATED_COLUMNS)

    print(f"kept {len(kept)}  gated(active) {len(gated)}")
    for why, n in sorted(reasons.items(), key=lambda kv: -kv[1]):
        print(f"  {why:10} {n}")
    fam = Counter(family(r["CLASS"]) for r in kept)
    print("  families:", ", ".join(f"{k} {v}" for k, v in fam.most_common(12)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
