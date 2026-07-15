RSpec.describe 'Resque::Plugin.lint compliance' do
  it 'passes Resque::Plugin.lint for Resque::Plugins::FairShare' do
    expect { Resque::Plugin.lint(Resque::Plugins::FairShare) }.not_to raise_error
  end

  it 'passes lint via the deprecated Resque::FairShare::Hooks alias' do
    expect { Resque::Plugin.lint(Resque::FairShare::Hooks) }.not_to raise_error
  end
end
