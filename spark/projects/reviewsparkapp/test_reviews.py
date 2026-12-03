import json
import os
import shutil
import tempfile
import unittest

import avgratings_reviews
import wcount_reviews

REVIEWS = [
    {"asin": "A1", "overall": 5.0, "reviewText": "good good item"},
    {"asin": "A1", "overall": 3.0, "reviewText": "ok"},
    {"asin": "B2", "overall": 1.0, "reviewText": "bad item"},
]
LINES = [json.dumps(r) for r in REVIEWS] + ["not a json", json.dumps({"asin": "C3"})]


class ExtractFunctionsTest(unittest.TestCase):

    def test_extract_words_skips_bad_records(self):
        words = list(wcount_reviews.extract_words(LINES))
        self.assertEqual(words.count(("good", 1)), 2)
        self.assertEqual(len(words), 6)

    def test_extract_prod_rating_skips_bad_records(self):
        pairs = list(avgratings_reviews.extract_prod_rating_per_partition(LINES))
        self.assertEqual(pairs, [("A1", 5.0), ("A1", 3.0), ("B2", 1.0)])


class SparkAppsTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        os.environ["SPARK_MASTER"] = "local[1]"
        cls.tmp = tempfile.mkdtemp()
        cls.input = os.path.join(cls.tmp, "reviews.json")
        with open(cls.input, "w") as f:
            f.write("\n".join(LINES) + "\n")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp)

    def read_output(self, path):
        with open(os.path.join(path, "part-00000")) as f:
            return dict(line.rstrip("\n").split("\t") for line in f)

    def test_wordcount_app(self):
        out = os.path.join(self.tmp, "wc")
        wcount_reviews.main("file://" + self.input, "file://" + out)
        result = self.read_output(out)
        self.assertEqual(result["good"], "2")
        self.assertEqual(result["item"], "2")

    def test_avg_rating_app(self):
        out = os.path.join(self.tmp, "avg")
        avgratings_reviews.main("file://" + self.input, "file://" + out)
        result = self.read_output(out)
        self.assertEqual(float(result["A1"]), 4.0)
        self.assertEqual(float(result["B2"]), 1.0)


if __name__ == "__main__":
    unittest.main()
