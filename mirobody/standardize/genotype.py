"""Normalize a raw genotype call against a public, versioned site record.

The raw spelling is retained by the caller. A site or strand that cannot be
verified produces ``unresolved``; it never becomes a reference genotype.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

NORMALIZER_VERSION = "1.5.2.1"
_COMPLEMENT = str.maketrans("ACGT", "TGCA")

# GRC human assembly reports (GRCh37) and Ensembl GRCh38 PAR annotation.
# Coordinates are 1-based, inclusive; an unknown build must not be inferred.
PAR_RANGES = {
    "GRCh37": {"X": ((60001, 2699520), (154931044, 155260560)),
               "Y": ((10001, 2649520), (59034050, 59373566))},
    "GRCh38": {"X": ((10001, 2781479), (155701383, 156030895)),
               "Y": ((10001, 2781479), (56887903, 57217415))},
}


def pseudoautosomal_status(chrom: str, pos37: int | None, pos38: int | None) -> bool | None:
    """Return PAR membership, or None when neither assembly has a position."""
    known = False
    for build, position in (("GRCh37", pos37), ("GRCh38", pos38)):
        if position is None:
            continue
        known = True
        if any(start <= position <= end for start, end in PAR_RANGES[build].get(chrom, ())):
            return True
    return False if known else None


@dataclass(frozen=True)
class NormalizedCall:
    rsid: str
    chrom: str
    pos37: int | None
    pos38: int | None
    ref: str | None
    alt: str | None
    gene: str | None
    gt: str | None
    call_status: str
    zygosity: str | None
    strand_check: str | None
    matched_build: str | None


def _alleles(value: str) -> tuple[str, ...]:
    text = value.upper().replace("/", "").replace("|", "")
    return tuple(text) if text and all(letter in "ACGTID" for letter in text) else ()


def normalize(
    *, rsid: str, chrom: str, position: int, genotype: str,
    strand: str = "plus", vcf_gt: str | None = None,
    vcf_ref: str | None = None, vcf_alt: str | None = None,
    site: Mapping[str, object] | None = None, sex: str = "unknown",
) -> NormalizedCall:
    """Return a call whose GT is set only when its reference is defensible."""
    basis = _basis(rsid, chrom, position, site, vcf_ref, vcf_alt)
    ref, alt = basis["ref"] or "", basis["alt"] or ""
    if sex == "female" and chrom == "Y" and genotype == "--":
        return _uncalled(basis, "not_applicable")
    if genotype == "--" or vcf_gt and "." in vcf_gt.replace("|", "/").split("/"):
        return _uncalled(basis, "no_call")
    if strand == "top":
        return _uncalled(basis, "unresolved", "top_unresolved")
    if site and not basis["matched_build"]:
        return _uncalled(basis, "unresolved", "coordinate_conflict")
    if vcf_gt is not None and ref and alt in {"", "."}:
        parts = vcf_gt.replace("|", "/").split("/")
        if all(part == "0" for part in parts):
            return NormalizedCall(**basis, gt=vcf_gt, call_status="called",
                                  zygosity=_zygosity(tuple(0 for _ in parts)), strand_check="vcf_plus")
    if not ref or not alt or alt == ".":
        return _uncalled(basis, "unresolved", "no_reference")
    if vcf_gt is not None:
        return _vcf_call(basis, site, vcf_gt, vcf_ref, vcf_alt, chrom, sex)
    return _array_call(basis, genotype, chrom, sex)


def _basis(rsid: str, chrom: str, position: int, site: Mapping[str, object] | None,
           vcf_ref: str | None, vcf_alt: str | None) -> dict:
    """What every call carries: the site's identity, its coordinates when the
    file's position matches one of its builds, its alleles and its gene."""
    canonical = str(site.get("rsid") or rsid) if site else rsid
    site_chrom = str(site.get("chrom") or chrom) if site else chrom
    pos37 = _positive(site.get("pos37")) if site else None
    pos38 = _positive(site.get("pos38")) if site else None
    ref = str(site.get("ref") or "").upper() if site else (vcf_ref or "").upper()
    alt = str(site.get("alt") or "").upper() if site else (vcf_alt or "").upper()
    gene_name = str(site.get("gene") or "") if site else ""
    # dbSNP may list several overlapping genes. A single HGNC query must not
    # silently pick one of them; wait for a one-to-many site index instead.
    gene = gene_name if gene_name and "," not in gene_name and len(gene_name) <= 32 else None
    matched_build = (
        "GRCh37" if pos37 == position and site_chrom == chrom else
        "GRCh38" if pos38 == position and site_chrom == chrom else None
    )
    return {
        "rsid": canonical, "chrom": site_chrom if matched_build else chrom,
        "pos37": pos37 if matched_build else None,
        "pos38": pos38 if matched_build else None,
        "ref": ref or None, "alt": alt or None, "gene": gene,
        "matched_build": matched_build,
    }


def _uncalled(basis: dict, status: str, check: str | None = None) -> NormalizedCall:
    return NormalizedCall(**basis, gt=None, call_status=status, zygosity=None, strand_check=check)


def _ploidy(basis: dict, chrom: str, sex: str, indices: tuple[int, ...]) -> tuple[int, ...] | str:
    """`indices` as many as the chromosome carries here, or the strand check
    that says why they cannot be."""
    ploidy = _ploidy_decision(chrom, sex, basis["pos37"], basis["pos38"], indices)
    if ploidy in {"haploid_conflict", "par_unknown"}:
        return ploidy
    return (indices[0],) if ploidy == "haploid" else indices


def _vcf_call(basis: dict, site: Mapping[str, object] | None, vcf_gt: str, vcf_ref: str | None,
              vcf_alt: str | None, chrom: str, sex: str) -> NormalizedCall:
    """A VCF already defines its own GT relative to REF/ALT. Preserve phasing
    and remap ALT indexes when dbSNP lists additional alleles."""
    ref, alts = basis["ref"], basis["alt"].split(",")
    file_ref = (vcf_ref or "").upper()
    file_alts = [] if not vcf_alt or vcf_alt == "." else vcf_alt.upper().split(",")
    if site and (ref != file_ref or len(file_alts) != len(set(file_alts))
                 or any(allele not in alts for allele in file_alts)):
        return _uncalled(basis, "unresolved", "reference_conflict")
    parts = vcf_gt.replace("|", "/").split("/")
    if not all(part.isdigit() and int(part) < 1 + len(file_alts) for part in parts):
        return _uncalled(basis, "unresolved", "invalid_gt")
    indexes = (0, *(alts.index(allele) + 1 for allele in file_alts)) if site else tuple(range(1 + len(file_alts)))
    indices = _ploidy(basis, chrom, sex, tuple(indexes[int(part)] for part in parts))
    if isinstance(indices, str):
        return _uncalled(basis, "unresolved", indices)
    separator = "|" if "|" in vcf_gt else "/"
    return NormalizedCall(**basis, gt=separator.join(str(index) for index in indices), call_status="called",
                          zygosity=_zygosity(indices), strand_check="vcf_plus")


def _array_call(basis: dict, genotype: str, chrom: str, sex: str) -> NormalizedCall:
    """A microarray's letters (or I/D for an indel) against the site's alleles,
    on the plus strand or, when only the complement fits, the minus strand."""
    ref, alts = basis["ref"], basis["alt"].split(",")
    bases = _alleles(genotype)
    if not bases:
        return _uncalled(basis, "unresolved", "unsupported_alleles")
    if "I" in bases or "D" in bases:
        if len(alts) != 1 or len(ref) == len(alts[0]):
            return _uncalled(basis, "unresolved", "indel_undefined")
        insertion = 1 if len(alts[0]) > len(ref) else 0
        mapping = {"I": insertion, "D": 1 - insertion}
        check = "indel_defined"
    else:
        reference_alleles = [ref, *alts]
        if any(len(allele) != 1 for allele in reference_alleles):
            return _uncalled(basis, "unresolved", "indel_undefined")
        mapping = {allele: i for i, allele in enumerate(reference_alleles)}
        check = "plus"
        if not all(base in mapping for base in bases):
            flipped = tuple(base.translate(_COMPLEMENT) for base in bases)
            if not all(base in mapping for base in flipped):
                return _uncalled(basis, "unresolved", "allele_conflict")
            bases = flipped
            check = "flipped"
        elif {ref, *alts} in ({"A", "T"}, {"C", "G"}):
            check = "palindromic_trusted"
    indices = _ploidy(basis, chrom, sex, tuple(mapping[base] for base in bases))
    if isinstance(indices, str):
        return _uncalled(basis, "unresolved", indices)
    gt = "/".join(str(i) for i in sorted(indices))
    return NormalizedCall(**basis, gt=gt, call_status="called", zygosity=_zygosity(indices), strand_check=check)


def _positive(value: object) -> int | None:
    number = int(value) if value is not None else 0
    return number if number > 0 else None


def _ploidy_decision(chrom: str, sex: str, pos37: int | None, pos38: int | None,
                     indices: tuple[int, ...]) -> str | None:
    if chrom != "MT" and not (sex == "male" and chrom in {"X", "Y"}):
        return None
    if chrom in {"X", "Y"}:
        par = pseudoautosomal_status(chrom, pos37, pos38)
        if par:
            return None
        if par is None and len(indices) > 1:
            return "par_unknown"
    return "haploid" if len(set(indices)) == 1 else "haploid_conflict"


def _zygosity(indices: tuple[int, ...]) -> str:
    if len(indices) == 1:
        return "hemizygous"
    return "homozygous" if len(set(indices)) == 1 else "heterozygous"


def infer_sex(*, x_total: int, x_heterozygous: int, y_called: int) -> str:
    """Call only with enough X markers to avoid inferring from a tiny panel."""
    if x_total < 1000:
        return "unknown"
    ratio = x_heterozygous / x_total
    if ratio >= 0.05 and y_called == 0:
        return "female"
    if ratio < 0.01 and y_called >= 10:
        return "male"
    return "unknown"
