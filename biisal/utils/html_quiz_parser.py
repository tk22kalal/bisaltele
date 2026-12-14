import re
import json

_ZW_RE = re.compile(r'[\u200b\u200c\u200d\u2060\ufeff]')
_CORRECT_LINE_RE = re.compile(r'^\s*<p>\s*<strong>\s*Correct answer:[^<]*</strong>\s*</p>\s*', re.I)
_BOT_LINE_RE = re.compile(r'<p>\s*@[\w.]+\s*</p>', re.I)
_EMPTY_P_RE = re.compile(r'<p>(?:&nbsp;|\s)*</p>$')
_DECODER = json.JSONDecoder()


def _clean(text) -> str:
    return _ZW_RE.sub('', text or '').strip()


def _clean_solution(html: str) -> str:
    html = _clean(html)
    html = _CORRECT_LINE_RE.sub('', html)
    html = _BOT_LINE_RE.sub('', html)
    html = html.strip()
    while True:
        tail = html[-200:]
        m = _EMPTY_P_RE.search(tail)
        if not m:
            return html
        html = html[:len(html) - len(tail) + m.start()].rstrip()


def _grab_js_array(html: str, pattern: str):
    m = re.search(pattern + r'\s*=\s*(?=\[)', html)
    if not m:
        return None
    try:
        return _DECODER.raw_decode(html, m.end())[0]
    except ValueError:
        return None


def safe_name(name: str) -> str:
    name = _clean(name)
    name = re.sub(r'[<>:"/\\|?*#%]', '', name)
    name = re.sub(r'\s+', '_', name)
    name = re.sub(r'_+', '_', name).strip('_.')
    return name[:120] or 'untitled'


def folder_name(part: str) -> str:
    part = re.sub(r'[_\-]+', ' ', _clean(part))
    return re.sub(r'\s+', ' ', part).strip()


def convert_question(q: dict):
    options = q.get('options') or []
    if not options:
        return None
    choices, correct_id = [], None
    for i, opt in enumerate(options, 1):
        choices.append({"id": i, "text": _clean(opt.get('text'))})
        if opt.get('correct') and correct_id is None:
            correct_id = i
    if correct_id is None:
        return None
    video = _clean(q.get('video')) or None
    return {
        "text": _clean(q.get('raw_text') or q.get('text')),
        "choices": choices,
        "correct_choice_id": correct_id,
        "solution": _clean_solution(q.get('explanation') or q.get('solution')),
        "question_images": [u for u in (q.get('question_images') or []) if u],
        "explanation_images": [u for u in (q.get('explanation_images') or []) if u],
        "explanation_video": video,
        "question_id": _clean(str(q.get('id') or '')),
        "difficulty": q.get('difficulty'),
    }


def build_quiz_json(title: str, raw_questions: list):
    questions, skipped = [], 0
    for q in raw_questions or []:
        c = convert_question(q)
        if c:
            questions.append(c)
        else:
            skipped += 1
    return {"meta": {"title": title}, "questions": questions}, skipped


def parse_html(html: str, html_file_name: str):
    """Return list of {'subpath': [folders], 'name': file_stem, 'data': dict, 'skipped': int}."""
    tests = _grab_js_array(html, r'const\s+TESTS_LIST')
    results = []
    if tests:
        single = len(tests) == 1
        for t in tests:
            stem = safe_name(html_file_name) if single else safe_name(t.get('title') or t.get('id'))
            subpath = [] if single else [folder_name(p) for p in (t.get('path') or []) if folder_name(p)]
            data, skipped = build_quiz_json(stem, t.get('questions'))
            results.append({'subpath': subpath, 'name': stem, 'data': data, 'skipped': skipped})
        return results
    questions = _grab_js_array(html, r'(?:const|let|var)?\s*questions')
    if questions:
        stem = safe_name(html_file_name)
        data, skipped = build_quiz_json(stem, questions)
        results.append({'subpath': [], 'name': stem, 'data': data, 'skipped': skipped})
    return results


def html_stem(file_name: str) -> str:
    stem = re.sub(r'\.html?$', '', file_name or '', flags=re.I)
    stem = re.sub(r'\s*@\w+\s*$', '', stem)
    return stem or 'untitled'
