from fintel_v6.silver import news_decisions


def test_exact_only_never_calls_optional_model(monkeypatch):
    monkeypatch.delenv('SEMANTIC_ENABLED', raising=False)

    def unexpected(*args):
        raise AssertionError('Optional semantic model was invoked')

    monkeypatch.setattr(news_decisions.SemanticIndex, 'warm', unexpected)
    monkeypatch.setattr(news_decisions.SemanticIndex, 'embed', unexpected)
    monkeypatch.setattr(news_decisions.SemanticIndex, 'match', unexpected)
    calls = []

    def predict(texts, metrics=None):
        calls.append(texts)
        return [{'sentiment': 'positive'} for _ in texts]

    monkeypatch.setattr(news_decisions, 'finbert', predict)
    decisions = news_decisions.Decisions()
    inserted = []
    monkeypatch.setattr(decisions, 'insert', lambda _, row, ident, canonical: inserted.append((row, ident, canonical)))
    timings = dict(embedding_ms=0., finbert_ms=0.)
    row = dict(article_id='verified-article', text='Test Finance reports higher earnings')
    decisions.classify_new(None, 'TESTFIN', [row], timings)
    assert not decisions.index.enabled
    assert calls == [['Financial market warmup'], [row['text']]]
    assert inserted == [(row, row['article_id'], True)]
    assert 'embedding' not in row and timings['embedding_ms'] == 0
