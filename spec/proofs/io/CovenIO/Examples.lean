import CovenIO.Waiting
import CovenIO.Downloads

namespace CovenIO.Examples

def downloaded : Downloads.State := ⟨[⟨0, [1, 2]⟩, ⟨1, [3, 4]⟩], false, false, some .network⟩
def diskFull : Downloads.Attempt :=
  ⟨.file 0 7, .ok (), true, true, .error .diskFull, true, ⟨2, [5, 6]⟩, 3, true, true⟩

theorem disk_failure_keeps_progress :
    Downloads.progress (Downloads.apply downloaded diskFull) = 4 ∧
    (Downloads.apply downloaded diskFull).pending = some (.failed .diskFull) ∧
    (Downloads.apply downloaded diskFull).pinned = false ∧
    (Downloads.apply downloaded diskFull).whole = false := by decide

example : Waiting.restart 100 1000 600 = 0 := by decide
example : Waiting.restart 100 (-1000) 600 = 600 := by decide

end CovenIO.Examples
