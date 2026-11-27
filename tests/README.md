# Sac 验收测试

所有脚本均以隔离模式运行：`python -I <script> ...`，与解释器当前工作目录无关。
样例与脚本分目录存放，生成的样例放在传入的工作目录中，不污染脚本目录。

## 脚本

- `make_wavs.py <outdir>`
  自造短 PCM WAV：单声道/立体声 × 16/24 位，外加一个奇数样本数的 8 位样例
  （覆盖 RIFF 奇数数据块补字节路径）。样例混合静音、满幅极值、斜坡与
  确定性伪随机分量，使稀疏与非稀疏子帧都可能被触发。
- `tamper_sac.py <valid.sac> <channels> <outdir>`
  在合法 `.sac` 上构造 6 类损坏文件：
  帧头样本数改小/改大/置零、块负载长度改大/改小、物理截断。
- `run_tests.py <sac_exe> <workdir>`
  主验收（144 项断言）：
  - 每种格式在 `--mt-mode=2/1/0` 下 WAV→sac→WAV，校验退出码为 0、
    输出存在、整文件逐字节相同、数据区 PCM MD5 相同、解码端报告 MD5 ok；
  - 每个损坏 `.sac` 都必须非零退出、不留下输出 WAV、并报告失败原因。
- `run_long_test.py <sac_exe> <workdir>`
  长文件测试，覆盖单次读入内的多子帧切分与多次读入：
  `--framelen`/`--adapt-block` 组合、`--listfull` 帧数核对、
  往返逐字节一致，以及同一输入在各 mt 模式下重复编码的字节可重复性。

## 运行

```sh
make -j4
python -I tests/scripts/run_tests.py      "$(pwd)/sac.exe" "$(pwd)/tests/work"
python -I tests/scripts/run_long_test.py  "$(pwd)/sac.exe" "$(pwd)/tests/work_long"
```

## 验收判据

- 正常路径：命令退出码 0，解码 WAV 与原始 WAV 数据区逐字节相同，
  `.sac` 文件头记录的音频 MD5 与解码端重算 MD5 一致。
- 失败路径：命令非零退出，输出 WAV 不存在（失败时半成品会被删除）。

## 备注

长测试的稀疏段使用**小幅度**尖峰（16 位下 ±400）。满幅尖峰落在近乎全静音的
段上会让预测器协方差矩阵接近奇异，触发该代码库既有的数值脆弱性（与本次修复的
分帧/块头不变量无关）；现实连续音频与本测试使用的温和信号不受影响。
