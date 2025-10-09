import os.path as path
import json
import re
from time import sleep
from pydantic import BaseModel
import prefect
from utils import prefect_iter

class WordFreqOutputItem(BaseModel):
    word: str
    freq: int


class WordFreqOutput(BaseModel):
    items: list[WordFreqOutputItem]


class TopWordOutputItem(BaseModel):
    word: str
    freq: int
    top_k: int


class TopWordOutput(BaseModel):
    items: list[TopWordOutputItem]


@prefect.task
def read_passage_words(file_path: str) -> list[str]:
    with open(file_path, "r", encoding="utf-8") as f:
        text = f.read()
        text = re.sub(r"[^a-zA-Z ]", "", text)

    words = text.split()

    return words


@prefect.task
def calc_word_freq(words: list[str]):
    word_cnt = {}
    # optionally, use prefect progress like tqdm to mointor progress
    for word in prefect_iter(words, desc="calc_word_freq"):
        sleep(0.02) # assume this step were slow
        if word in word_cnt:
            word_cnt[word] += 1
        else:
            word_cnt[word] = 1

    return WordFreqOutput(
        items=[WordFreqOutputItem(word=k, freq=v) for k, v in word_cnt.items()]
    )


@prefect.task
def read_word_freq(file_path: str) -> WordFreqOutput:
    with open(file_path, "r", encoding="utf-8") as f:
        return WordFreqOutput.model_validate(json.load(f))


@prefect.task
def read_stop_words(file_path: str) -> list[str]:
    with open(file_path, "r", encoding="utf-8") as f:
        return f.read().split()


@prefect.task
def calk_topk_words(
    word_freq_data: WordFreqOutput, stop_words: list[str], topk: int
) -> TopWordOutput:
    top_words = list(filter(lambda x: x.word not in stop_words, word_freq_data.items))
    top_words.sort(key=lambda x: x.freq, reverse=True)
    top_words = top_words[:topk]

    output = TopWordOutput(
        items=[
            TopWordOutputItem(word=k.word, freq=k.freq, top_k=i + 1)
            for i, k in enumerate(top_words)
        ]
    )
    return output


@prefect.task
def save_topk_words(file_path: str, output: TopWordOutput):
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(output.model_dump(), f, ensure_ascii=False, indent=4)


@prefect.flow(name="top_words", log_prints=True)
def top_words_main(data_dir: str, topk: int = 10):
    print(f"flow PID: {os.getpid()}")
    words = read_passage_words(path.join(data_dir, "passage.txt"))
    word_freq_data = calc_word_freq(words)
    stop_words = read_stop_words(path.join(data_dir, "stop_words.txt"))
    output = calk_topk_words(word_freq_data, stop_words, topk)
    save_topk_words(path.join(data_dir, "top_k.json"), output)


@prefect.flow(name="xxx")
def task_xxx_main():
    pass

if __name__ == "__main__":
    from prefect.testing.utilities import prefect_test_harness
    # ignore outer prefect server
    with prefect_test_harness():
        top_words_main("./data", topk=10)