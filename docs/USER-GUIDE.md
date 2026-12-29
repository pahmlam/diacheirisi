# Hướng dẫn sử dụng Diacheirisi (Cho người mới bắt đầu)

**Diacheirisi** là bảng điều khiển chạy cục bộ (*local-first*) giúp bạn điều phối nhiều agent **Codex** cùng lúc trên các dự án Git của mình: chia việc theo đồ thị phụ thuộc (DAG), tách từng agent vào Git worktree riêng, quản lý phê duyệt (Approval), kiểm tra chất lượng (Quality Gate), theo dõi token theo từng lượt (per-turn) và chỉ gộp code vào branch chính khi bạn đồng ý.

> **3 nguyên tắc an toàn luôn được giữ:**
> 1. **Không tự động `git push`** hay sửa thẳng branch `main` của bạn — mọi thay đổi nằm trong worktree/branch riêng `diacheirisi/...` cho tới khi bạn bấm **Accept → Apply**.
> 2. **Không tự động duyệt lệnh nguy hiểm** — tắt trình duyệt hay hết thời gian chờ sẽ không bao giờ tự thành "đồng ý".
> 3. **Dùng chính tài khoản `codex` trên máy bạn** — không yêu cầu nhập API key rời và không tự chuyển tài khoản khi hết quota.

---

## Mục lục

1. [Tổng quan luồng làm việc](#1-tổng-quan-luồng-làm-việc)
2. [Cài đặt & Khởi chạy bằng terminal](#2-cài-đặt--khởi-chạy-bằng-terminal)
3. [Hướng dẫn sử dụng từng bước trên giao diện Web](#3-hướng-dẫn-sử-dụng-từng-bước-trên-giao-diện-web)
   - [Bước 1: Kiểm tra hệ thống (`09 setup`)](#bước-1-kiểm-tra-hệ-thống-09-setup)
   - [Bước 2: Đăng ký & tin cậy repo Git (`projects`)](#bước-2-đăng-ký--tin-cậy-repo-git-projects)
   - [Bước 3: Giao việc nhanh hoặc lập kế hoạch DAG (`01 overview` / `05 plan`)](#bước-3-giao-việc-nhanh-hoặc-lập-kế-hoạch-dag-01-overview--05-plan)
   - [Bước 4: Theo dõi toàn bộ DAG (`02 runs`)](#bước-4-theo-dõi-toàn-bộ-dag-02-runs)
   - [Bước 5: Quan sát agent, token và can thiệp (`03 agents`)](#bước-5-quan-sát-agent-token-và-can-thiệp-03-agents)
   - [Bước 6: Phê duyệt lệnh của agent (`04 approvals`)](#bước-6-phê-duyệt-lệnh-của-agent-04-approvals)
   - [Bước 7: Kiểm tra diff, Gate & gộp code (`06 review`)](#bước-7-kiểm-tra-diff-gate--gộp-code-06-review)
4. [Theo dõi tổng quan, chi phí token & cấu hình](#4-theo-dõi-tổng-quan-chi-phí-token--cấu-hình)
   - [Bảng điều khiển tổng quan (`01 overview`)](#bảng-điều-khiển-tổng-quan-01-overview)
   - [Lịch sử token theo từng prompt (`07 usage`)](#lịch-sử-token-theo-từng-prompt-07-usage)
   - [Cài đặt, dọn dữ liệu & sao lưu (`10 settings`)](#cài-đặt-dọn-dữ-liệu--sao-lưu-10-settings)
5. [Phím tắt, chế độ phê duyệt & xử lý sự cố thường gặp](#5-phím-tắt-chế-độ-phê-duyệt--xử-lý-sự-cố-thường-gặp)

---

## 1. Tổng quan luồng làm việc

```mermaid
flowchart LR
    A["1. Cài & chạy\ndiacheirisi start"] --> B["2. Mở URL pairing\nkiểm tra /setup"]
    B --> C["3. Đăng ký & Trust\nrepo Git (/projects)"]
    C --> D["4. Tạo Plan/DAG\nhoặc Manual Task"]
    D --> E["5. Theo dõi Run,\nAgent & Approval"]
    E --> F["6. Review & Gates\n(/review)"]
    F --> G["7. Accept -> Export patch\nhoặc Apply vào main"]
```

---

## 2. Cài đặt & Khởi chạy bằng terminal

### 2.1. Yêu cầu sẵn trên máy
- `codex` CLI đã đăng nhập (`codex login status` báo đã đăng nhập).
- `git` (`>= 2.34.1`) và `uv` (đã có sẵn ở `/home/pahmlam/.local/bin`).

### 2.2. Cài đặt lệnh `diacheirisi` dùng toàn cục (chỉ làm 1 lần)

```bash
# Cài trực tiếp từ mã nguồn local (sửa code trong repo là ăn ngay)
uv tool install --editable /home/pahmlam/Documents/diacheirisi
```

*(Nếu muốn cài dạng đóng gói độc lập: `uv tool install --force /home/pahmlam/Documents/diacheirisi`.)*

### 2.3. Khởi chạy hằng ngày

```bash
# 1. Kiểm tra nhanh Codex, Git, login, DB
diacheirisi doctor

# 2. Khởi chạy nền (mặc định mở tại http://127.0.0.1:8765)
diacheirisi start
```

Khi khởi chạy thành công, terminal sẽ in ra 2 dòng tương tự:

```text
Diacheirisi started (pid=12345, url=http://127.0.0.1:8765)
Pair browser once: http://127.0.0.1:8765/#token=xxxxxxxxxxxxxxxx
```

- **Bước quan trọng:** Copy và mở đúng đường dẫn `Pair browser once: http://127.0.0.1:8765/#token=...` trên trình duyệt **một lần**. Đường dẫn này ghép cặp phiên bảo mật (`HttpOnly` cookie) và tự động đưa bạn vào giao diện chính.
- Đóng tab trình duyệt **không** tắt Diacheirisi; các agent vẫn chạy tiếp dưới nền.

### 2.4. Các lệnh terminal hay dùng

| Lệnh | Tác dụng |
|---|---|
| `diacheirisi doctor` | Kiểm tra môi trường (Codex version, login, Git, SQLite, quyền thư mục) |
| `diacheirisi start` | Khởi chạy daemon chạy nền (thêm `--foreground` nếu muốn xem trực tiếp trên terminal, `--port 8888` để đổi cổng) |
| `diacheirisi status` | Kiểm tra daemon đang chạy hay đã dừng |
| `diacheirisi stop` | Tắt daemon an toàn |
| `diacheirisi backup` | Sao lưu SQLite + artifact (không chứa token đăng nhập) |
| `diacheirisi restore <thư-mục-backup>` | Khôi phục dữ liệu (phải chạy `diacheirisi stop` trước) |

---

## 3. Hướng dẫn sử dụng từng bước trên giao diện Web

Thanh điều hướng bên trái luôn hiển thị 11 màn hình chính; góc trên bên phải luôn có trạng thái runtime (`runtime ok`), dung lượng quota (`quota 5h`), nút đổi giao diện `[ theme: mono ]` và nút dừng khẩn cấp **`[ E-STOP ]`**.

### Bước 1: Kiểm tra hệ thống (`09 setup`)

Vào **`09 setup`** ở menu trái ngay trong lần đầu sử dụng để chắc chắn Codex và các tính năng cốt lõi đang ở trạng thái sẵn sàng.

![Màn hình Setup & Runtime](guide/images/01-setup.png)

**Cần xem gì ở đây:**
- Khối **`$ diacheirisi doctor`** (trên trái): Đảm bảo `codex runtime`, `protocol fp` và `auth` đều hiện `[OK]`.
- Khối **`— runtime host —`** (trên phải): Hiển thị chế độ chạy (`stdio-child` — lưu ý khởi động lại Diacheirisi sẽ dừng agent đang chạy), trạng thái `connected: yes` và tài khoản Codex đang dùng.
- Bảng **`— capability matrix —`**: Cho biết binary Codex hiện tại hỗ trợ tính năng nào (`[supported]`, `[off]`, `[unsupported]`).

---

### Bước 2: Đăng ký & tin cậy repo Git (`projects`)

Diacheirisi **không bao giờ tự đụng vào thư mục chưa được bạn xác nhận tin cậy**. Vào **`projects`** ở cuối menu trái để đăng ký repo của bạn.

![Màn hình đăng ký và tin cậy Project](guide/images/02-projects.png)

**Cách thao tác:**
1. Nhập đường dẫn tuyệt đối tới thư mục Git repo local vào ô **`canonical repository path`** (ví dụ: `/home/pahmlam/projects/my-app`).
2. Điền **`default base ref`** (thường là `main`).
3. Chọn **`approval profile`**:
   - `balanced` *(mặc định — khuyên dùng)*: Tự chuyển task tiếp theo khi gate đạt; vẫn hỏi bạn với lệnh rủi ro, duyệt plan và gộp code cuối.
   - `strict`: Hỏi bạn ở mọi bước duyệt task và retry.
   - `autonomous-readonly`: Chỉ cho phép các task đọc/phân tích, chặn mọi yêu cầu ghi file.
4. Bấm **`[ register project ]`**, sau đó bấm **`[ trust project ]` → `[ confirm trust ]`** cho tới khi cột `TRUST STATUS` hiện **`✓ TRUSTED`**.

---

### Bước 3: Giao việc nhanh hoặc lập kế hoạch DAG (`01 overview` / `05 plan`)

Bạn có **3 cách** giao việc cho Codex tùy độ phức tạp:

- **Cách A — Giao nhanh 1 việc lẻ (cho người mới bắt đầu):** Vào **`01 overview`**, kéo tới khung **`— manual task (P1 dispatch) —`**, chọn project, nhập `writePaths` (ví dụ `src/**`), tiêu đề, yêu cầu rồi bấm **`[ dispatch task ]`**.
- **Cách B — Nhờ AI Planner tự chia kế hoạch từ mục tiêu:** Vào **`05 plan`**.
- **Cách C — Tự nhập DAG YAML/JSON:** Vào **`02 runs`**, bấm **`[ + new workflow / run ]`**.

![Màn hình Plan Editor](guide/images/03-plan-editor.png)

**Khi dùng `05 plan`:**
1. Chọn **Project (trusted)**, chọn khung mẫu ở **template skeleton** (hoặc chọn trực tiếp 5 mẫu ở cột trái `# templates`: *Feature*, *Bug fix*, *Code review*, *Refactor*, *Research*).
2. Viết mục tiêu chi tiết vào ô **`goal (verbatim)`**.
3. Bấm **`[ create draft & generate plan ]`** để Codex read-only đề xuất kế hoạch gồm các task, phụ thuộc và phạm vi file được phép sửa.
4. Rà lại kế hoạch (hoặc bấm **`[ ask planner to revise ]`** nếu muốn sửa), sau đó bấm **`[ approve plan ]`** để bắt đầu chạy.

---

### Bước 4: Theo dõi toàn bộ DAG (`02 runs`)

Khi một workflow chạy nhiều task cùng lúc, **`02 runs`** (Run Control Room) là nơi trực quan nhất để giám sát.

![Màn hình Run Control Room với đồ thị DAG](guide/images/04-run-control-room.png)

**Các vùng trên màn hình:**
- **Cột trái:** Trạng thái tổng thể của run (`RUNNING`, `AWAITING_ACCEPTANCE`, `PAUSED`, `COMPLETED`), số task xong (`tasks 0/4`), và danh sách các run để chuyển qua lại.
- **Vùng giữa (`— task graph —`):** Đồ thị DAG hiển thị từng task và mũi tên phụ thuộc. Bạn có thể chuyển qua dạng bảng bằng nút **`[graph]` / `list`**. Nhấp vào bất kỳ ô task nào để xem chi tiết mà không gửi lệnh.
- **Cột phải (`— selected: ... —`):** Chi tiết task đang chọn: trạng thái (`RUNNING`, `PENDING`), lý do đang bị chặn (`BLOCKED BY: DEPENDENCY`, `APPROVAL_PENDING`, `QUOTA`...), số lượt thử (`attempt`), phạm vi file được giữ chỗ (`path reservation`), kết quả gate, và các nút điều khiển (`steer`, `interrupt`, `retry`, `cancel`, `accept`, `handoff`).
- **Thanh dưới cùng:** 6 tab theo dõi theo thời gian thực: `timeline`, `commands`, `file changes`, `gates`, `messages`, `audit`.

---

### Bước 5: Quan sát agent, token và can thiệp (`03 agents`)

Vào **`03 agents`** (Agent Console) để xem chi tiết từng agent đang làm gì, đọc log sự kiện, xem file thay đổi và kiểm soát token theo từng lượt.

![Màn hình Agent Console và thẻ Token Usage](guide/images/05-agent-console.png)

**Những điểm quan trọng cần biết:**
- **Hàng nút trên cùng:** Chọn agent cần xem (nhãn `(MANAGED)` là agent do Diacheirisi điều phối; bạn cũng có thể bấm **`[ import threads ]`** để nạp lịch sử thread cũ từ tài khoản Codex).
- **Thẻ Token Usage ngay dưới mỗi turn:** Hiển thị rõ `input`, `cached`, `uncached`, `output`, `reasoning`, `total`, và tỉ lệ `cache hit` (những trường runtime không cung cấp sẽ ghi rõ `N/A`, không bịa bằng `0`).
- **Cột phải (`output` / `diff` / `files`):** Xem luồng output, so sánh code (`git diff`) và danh sách file chạm tới.
- **Can thiệp trực tiếp ở đáy màn hình:**
  - **`steer`**: Gửi thêm chỉ dẫn ngay vào turn *đang chạy* (ví dụ nhắc agent kiểm tra lại một file fixture).
  - **`interrupt turn`**: Yêu cầu dừng turn hiện tại (không tự xóa/rollback file agent đã sửa dở).
  - **`follow-up`**: Gửi thêm lượt mới khi turn trước đã kết thúc.

---

### Bước 6: Phê duyệt lệnh của agent (`04 approvals`)

Khi Codex cần chạy lệnh hoặc sửa file vượt phạm vi tự động, menu trái sẽ hiện số lượng đang chờ (ví dụ `04 approvals [1]`). Vào **`04 approvals`** để xử lý.

![Màn hình Approvals Inbox](guide/images/06-approvals.png)

**Cách duyệt nhanh & an toàn:**
- Cột giữa liệt kê các yêu cầu đang chờ (`pending`) và đã quyết định (`decided`).
- Cột phải hiển thị rõ lệnh sắp chạy (ví dụ `$ python3 -m unittest -q`), thư mục làm việc (`cwd` — nằm trong worktree cô lập), `thread / turn` và `policy ref`.
- Chọn một trong hai nút (hoặc dùng phím tắt):
  - **`[a] allow once`**: Chỉ cho phép **đúng lần này**.
  - **`[d] deny`**: Từ chối (có thể nhập lý do ở ô `reason` để lưu audit).
- Nút `allow for session` mặc định bị khóa để tránh cấp quyền mở rộng ngoài ý muốn.

---

### Bước 7: Kiểm tra diff, Gate & gộp code (`06 review`)

Khi tất cả task trong run đã hoàn thành, run chuyển sang **`AWAITING_ACCEPTANCE`**. Vào **`06 review`** (hoặc bấm link `[ review candidate ]` từ Run Control Room).

![Màn hình Review & Acceptance](guide/images/07-review-acceptance.png)

**Quy trình 3 bước để chốt code an toàn:**
1. **Kiểm tra ứng viên tích hợp (`candidate`):**
   - Xem commit candidate (`bfcdf72 [READY]`), số file thay đổi (`4 files · +15 -0`), và bảng **`— gates on ... —`** (`mergeability [PASS]`, `independent_review [PASS]`). Bấm `view evidence` để xem log/bằng chứng chi tiết.
   - Nếu branch `main` của bạn có commit mới trong lúc agent chạy, mục `target` sẽ cảnh báo lệch (`divergence`) và không cho apply bừa.
2. **Chấp nhận kết quả — bấm `[ accept <sha> ]`:**
   - Thao tác này đánh dấu run `COMPLETED`, **nhưng vẫn chưa chạm vào branch `main` của bạn**.
3. **Đưa code về branch của bạn (tự chọn 1 trong 2):**
   - **`export patch`**: Xuất ra file `.patch` thuần để bạn tự kiểm tra hoặc `git apply` thủ công.
   - **`apply to main`** *(chỉ mở khóa sau khi bấm `accept`)*: Gộp fast-forward an toàn vào branch đích local sau khi kiểm tra working tree sạch và đúng commit `HEAD`. Diacheirisi **không bao giờ tự `git push`** — bước push lên remote luôn do bạn tự quyết định.

---

## 4. Theo dõi tổng quan, chi phí token & cấu hình

### Bảng điều khiển tổng quan (`01 overview`)

Màn hình trang chủ hiển thị nhanh số run đang chạy, số slot agent đang dùng (`AGENT SLOTS`), số phê duyệt đang chờ (`INBOX`), dung lượng quota (`QUOTA · 5H WINDOW`), danh sách active runs và form giao nhanh **Manual Task**.

![Màn hình Overview](guide/images/08-overview.png)

---

### Lịch sử token theo từng prompt (`07 usage`)

Màn hình **`07 usage`** giúp bạn tra cứu chính xác prompt nào tốn bao nhiêu token (`INPUT`, `CACHED`, `UNCACHED`, `OUTPUT`, `TOTAL`, `CACHE %`), lọc theo project/run/agent/trạng thái/múi giờ, và xuất báo cáo bằng **`[ export csv ]`** hoặc **`[ export json ]`**.

![Màn hình Prompt Usage History](guide/images/09-usage-history.png)

*(Ngoài ra, màn hình **`08 analytics`** cung cấp tổng hợp thời gian chạy, tỉ lệ đạt gate, tải phê duyệt và cảnh báo từ Supervisor.)*

---

### Cài đặt, dọn dữ liệu & sao lưu (`10 settings`)

Màn hình **`10 settings`** quản lý cấu hình runtime, scheduler, policy, ngân sách token, thời gian lưu trữ và sao lưu.

![Màn hình Settings](guide/images/10-settings.png)

**Lưu ý ý nghĩa 3 nhãn bên cạnh mỗi mục cấu hình:**
- **`[hot]`**: Đổi là có hiệu lực ngay.
- **`[drain]`**: Có hiệu lực sau khi các run hiện tại kết thúc/ổn định.
- **`[locked]`**: Bất biến an toàn (ví dụ không bao giờ auto-push, không tự fallback auth) — không thể tắt.

**Sao lưu & dọn dữ liệu an toàn:**
- Bấm **`[ preview prune ]`** để xem trước dữ liệu hết hạn trước khi xóa; Diacheirisi không bao giờ xóa artifact đang được tham chiếu hay baseline của task đang chạy.
- Bấm **`[ backup now ]`** để tạo bản sao lưu đầy đủ kèm mã kiểm tra SHA-256.

---

## 5. Phím tắt, chế độ phê duyệt & xử lý sự cố thường gặp

### Phím tắt hữu ích
- Tại **`04 approvals`**: `j` / `k` di chuyển lên xuống giữa các yêu cầu, `a` để **Allow once**, `d` để **Deny**.
- Ở thanh header mọi màn hình: **`[ pause admission ]`** ngừng nhận thêm task mới nhưng để task đang chạy làm nốt; **`[ E-STOP ]`** dừng khẩn cấp toàn bộ admission và ngắt mọi turn đang chạy (trạng thái stop giữ nguyên cả khi restart cho tới khi bạn chủ động mở lại).

### Xử lý nhanh một số trạng thái hay gặp

| Trạng thái / Thông báo | Nguyên nhân | Cách xử lý |
|---|---|---|
| `SETUP_REQUIRED` | Chưa chạy `codex login` hoặc thiếu `codex` / `git` | Chạy `codex login` rồi chạy `diacheirisi doctor`, sau đó bấm `[ refresh runtime ]` trên `/setup` |
| `BLOCKED: QUOTA` | Tài khoản Codex chạm giới hạn quota tạm thời | Đợi quota reset; không cần tắt app, scheduler tự giữ trạng thái an toàn |
| `BLOCKED: MANUAL_ACTION` | Gate cần chạy lệnh trong repo nhưng chưa có sandbox executor và project chưa bật `trusted-host` | Bật `executionTrust: trusted-host` cho project nếu bạn tin tưởng repo, hoặc tự chạy test rồi bấm `[ manual evidence ]` |
| `[STALE]` ở gate/review | Code candidate hoặc artifact đầu vào đã thay đổi sau lần kiểm tra trước | Chạy lại gate/review trên commit SHA mới trước khi bấm `accept` |
| `409 TARGET_DIVERGED` khi Apply | Branch `main` đã có commit mới khác lúc bắt đầu run | Bấm `[ build candidate ]` lại hoặc chọn `export patch` để tự merge |
| Khởi động báo lỗi DB hỏng | File SQLite bị hỏng đột ngột | Diacheirisi không tự xóa DB. Chạy `diacheirisi doctor` xem backup gần nhất rồi chạy `diacheirisi stop && diacheirisi restore <backup-dir>` |
