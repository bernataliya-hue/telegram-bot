import unittest

from birthday_formatting import display_birth_date, parse_vk_birth_date


class BirthdayFormattingTests(unittest.TestCase):
    def test_parses_full_vk_birthday(self):
        self.assertEqual(parse_vk_birth_date("5.9.1990"), "1990-09-05")

    def test_keeps_vk_birthday_when_year_is_hidden(self):
        self.assertEqual(parse_vk_birth_date("05.09"), "1900-09-05")

    def test_formats_full_and_yearless_birthdays(self):
        self.assertEqual(display_birth_date("1990-09-05"), "05.09.1990")
        self.assertEqual(display_birth_date("05.09"), "05.09")


if __name__ == "__main__":
    unittest.main()
