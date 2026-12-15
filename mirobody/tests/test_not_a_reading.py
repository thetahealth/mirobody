"""What a report prints beside its readings is not one of them.

A report's header (`姓名 张三`), its column titles (`单位`, `检测方法`, `备注`),
an identifier (`Specimen ID`, `序列号`), a scanner's setting (`深度 16 cm`), a
record's heading (`手术记录`), a note (`心情 不错`) and the room's air (`室温`,
`PM2.5`) each found a LOINC code by its words alone: `姓名` a pathologist's
name, `单位` a count of transfused red-cell units, `Method` a left-atrial
volume. Every code came from the name; none was a reading of the person.

Two mechanisms, both in the resolver, so `standardize_reading`,
`resolve_indicator` and the upload agree:

* a name listed `!not_reading` in `resolver_overrides.tsv` is refused, and the
  upload drops its row (the list #235 started in the upload path alone);
* a name that reaches a code about somebody or something else (a person's
  name, the room, the clinician, which device) is refused by the code's axes,
  and the upload keeps the row uncoded, since a misread analyte lands there
  too.

Every value below is synthetic.
"""

import pytest

from mirobody import standardize
from mirobody.standardize.observation import decision, standardize_reading
from mirobody.kernel.resolver import get_resolver, resolve, resolve_reading
from mirobody.standardize.parse import KIND_NOMINAL
from mirobody.standardize.terminology import resolve_indicators

#: Each as printed, with what was printed beside it, and the code it reached
#: before it was listed.
LISTED = [
    ("姓名", "张三", "", "19139-5"),            # Pathologist name
    ("检验科", "", "", "72281-9"),              # days in therapeutic INR range
    ("Specimen ID", "", "", "10691-4"),         # toxic mushroom identified
    ("单位", "", "", "51880-3"),                # packed red-cell units given
    ("检测方法", "", "", "54453-6"),            # semen analysis test method
    ("仪器", "", "", "41960-6"),                # type of HbA1c device
    ("备注", "", "", "14869-2"),                # pathologist review
    ("Comments", "", "", "14869-2"),
    ("Method", "ECLIA", "", "79983-3"),         # left atrial end-systolic volume
    ("深度", "", "", "9798-0"),                 # depth of a stone
    ("Depth", "16", "cm", "9798-0"),
    ("手术记录", "", "", "10214-5"),            # anaesthesia duration
    ("Allergies", "", "", "45675-6"),
    ("心情", "不错", "", "97884-1"),            # taking medicine for sleep or mood
    ("序列号", "", "", "104773-7"),             # NCBI sample accession number
    ("室温", "", "", "60832-3"),
    ("Room temperature", "", "", "60832-3"),
    ("PM2.5", "", "", "106008-6"),
]


@pytest.mark.parametrize(("name", "value", "unit", "was"), LISTED)
def test_a_listed_name_is_refused_as_not_a_reading(name, value, unit, was):
    found = resolve_reading(name, value or None, unit or None)
    assert (found.loinc, found.method, found.reason_kind) == ("", "refused", "not_reading"), was
    assert get_resolver().not_a_reading(name)


@pytest.mark.parametrize(("name", "value", "unit", "was"), LISTED)
def test_standardize_reading_gives_no_coding_and_says_why(name, value, unit, was):
    observation = standardize_reading(name, value or None, unit or None)
    assert "coding" not in observation["code"]
    # `Allergies` with no value is also a diagnosis by name, and the
    # complaint axis says so first; either way nothing is coded.
    assert decision(observation)["reasonKind"] in ("not_reading", "condition")


def test_resolve_indicator_says_not_a_reading():
    rows = {r["name"]: r for r in resolve_indicators(["单位", "Specimen ID", "血红蛋白"])["results"]}
    assert rows["单位"]["reason_kind"] == rows["Specimen ID"]["reason_kind"] == "not_reading"
    assert "not a measurement of the person" in rows["单位"]["reason"]
    assert rows["血红蛋白"]["loinc"] == "718-7"


@pytest.mark.parametrize("name", ["ＦＲ", "既往史：", "備註", " 单位 "])
def test_every_spelling_of_a_listed_name_is_listed(name):
    """A full-width OCR, a model that kept the colon, the Traditional script
    and stray spaces fold to the listed row."""
    assert get_resolver().not_a_reading(name)
    assert resolve(name).reason_kind == "not_reading"


@pytest.mark.parametrize(("name", "code"), [
    ("Name", "19132-0"),                         # Mother's name
    ("Attending physician name", "52526-1"),     # a clinician's name
    ("Referring physician phone number", "81230-5"),
    ("Fine inhalable particles", "106008-6"),    # the community's air
    ("环境温度", "60832-3"),                     # the room
    ("Vendor device name", "41897-0"),           # which device
])
def test_a_code_about_someone_else_is_refused_by_its_axes(name, code):
    found = resolve(name)
    assert (found.loinc, found.reason_kind, found.rejected_code) == ("", "not_reading", code)
    # Refused, but not a listed name: the upload keeps such a row, uncoded.
    assert not get_resolver().not_a_reading(name)


def test_the_upload_coder_closes_it_and_asks_no_one():
    """A refusal that carries a rejected code is, everywhere else, a unit
    contradicting the analyte: a question for a person. This one is not."""
    coding = standardize.code("Name", name_key="name", local_key="name", value_kind=KIND_NOMINAL,
                              value_text="Jane Doe")
    assert (coding.outcome, coding.reason, coding.code) == ("refused", "engine:refused", None)
    assert "rejected=19132-0" in coding.evidence


@pytest.mark.parametrize(("name", "value", "unit", "code"), [
    # Short or look-alike names that are analytes, beside the listed ones.
    ("深度睡眠", "95", "min", "93831-6"),
    ("Vitamin D", "30", "ng/mL", "1989-3"),
    ("25-羟基维生素D", "30", "ng/mL", "1989-3"),
    ("D-dimer", "0.3", "mg/L", "48058-2"),
    ("体温", "36.8", "Cel", "8310-5"),
    ("Body temperature", "36.8", "Cel", "8310-5"),
    # A device SYSTEM is about the person when the property is a result,
    # and an identifier on a specimen is a genotype.
    ("Bacteria identified in Implanted device by Culture", "Staphylococcus aureus", "", "78356-3"),
    ("APOE gene allele 1", "e3", "", "34731-0"),
    # A watch's altitude is in the device catalogue as 41905-1; refusing a
    # typed `Altitude` would disagree with that series.
    ("Altitude", "1500", "m", "41905-1"),
])
def test_a_reading_beside_them_keeps_its_code(name, value, unit, code):
    assert resolve_reading(name, value, unit).loinc == code
    assert not get_resolver().not_a_reading(name)


def test_an_ecg_conclusion_under_its_exam_name_keeps_its_code():
    """`心电图检查` is not listed: with nothing beside it, it is the ECG
    section's heading, and with a conclusion beside it, 8612-4 is that
    conclusion's code. A name row would refuse both."""
    assert resolve_reading("心电图检查", "窦性心律", None).loinc == "8612-4"
