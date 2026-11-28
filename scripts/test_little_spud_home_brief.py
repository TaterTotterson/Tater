import unittest

from tater.spudlink.home_brief import build_cached_home_brief


class HomeBriefTests(unittest.TestCase):
    def test_only_weather_and_awareness_display_fields_are_exposed(self):
        brief = build_cached_home_brief(
            {
                "overview": {"text": "Private calendar.", "updated_at": 300},
                "personal": {"text": "Private outlook.", "updated_at": 300},
                "environment": {
                    "text": "It's 63°F. Rain is likely later.",
                    "updated_at": 100,
                    "error": "Private provider logs.",
                },
                "awareness": {
                    "text": "A delivery arrived at 8:42 a.m. this morning. The driveway is quiet.",
                    "updated_at": 200,
                },
            }
        )
        self.assertEqual(brief["updated_at"], 100)
        self.assertEqual(brief["text"], "It's 63°F. A delivery arrived at 8:42 a.m. this morning.")
        self.assertEqual(
            brief["sections"],
            [
                {"id": "environment", "title": "Weather", "text": "It's 63°F. Rain is likely later.", "updated_at": 100},
                {
                    "id": "awareness",
                    "title": "Awareness",
                    "text": "A delivery arrived at 8:42 a.m. this morning. The driveway is quiet.",
                    "updated_at": 200,
                },
            ],
        )

    def test_missing_brief_is_omitted_and_partial_brief_is_supported(self):
        self.assertIsNone(build_cached_home_brief({}))
        self.assertIsNone(build_cached_home_brief({"awareness": {"text": "Invalid", "updated_at": "nan"}}))
        brief = build_cached_home_brief({"environment": {"text": "  Clear.\n  ", "updated_at": "123"}})
        self.assertEqual(brief["text"], "Clear.")
        self.assertEqual(brief["updated_at"], 123)
        self.assertEqual(len(brief["sections"]), 1)

    def test_long_display_text_is_bounded(self):
        brief = build_cached_home_brief({"environment": {"text": "Windy " * 200, "updated_at": 123}})
        self.assertLessEqual(len(brief["text"]), 160)
        self.assertLessEqual(len(brief["sections"][0]["text"]), 600)
